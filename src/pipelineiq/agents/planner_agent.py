"""Planner agent: maps profiled tables onto the rule pack's logical model and proposes a pipeline spec.

Instructions live in ``definitions/planner.md``. The model answers with ids only; deterministic validation
rejects anything the profile or the rule pack does not support. Code then scores every decision
(``confidence.py``), saves the draft spec with resolved names and opens an approval request for each
decision that needs a human.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from pipelineiq.agents.base import Agent, Tool, ToolRegistry, write_debug_transcript
from pipelineiq.agents.profiler_agent import MAX_PROBLEMS_REPORTED, ProfileTools, _identifiers, load_profile
from pipelineiq.confidence import column_stats, score_plan
from pipelineiq.evidence import is_verbatim
from pipelineiq.guarded_llm import AgentOutputError, GuardedLLM
from pipelineiq.profile_inventory import Inventory
from pipelineiq.profile_signals import detect_signals, signals_prompt

from pipelineiq.rulepack import DecisionKind, EvidenceKind, FieldRole, RulePack, load_rule_pack, rule_fields
from pipelineiq.settings import Settings
from pipelineiq.spec import (
    OP_DECISION_KINDS,
    cites,
    link_targets,
    linked_decision,
    PipelineSpec,
    PlannerOutput,
    TransformOp,
    resolve_spec,
)

PACK_SECTIONS = ("entities", "conventions", "reason_codes", "rules", "gold", "approval_policy")
_ID_COLUMN, _ID_TABLE, _ID_SIGNAL = (re.compile(p) for p in (r"^C\d{3,}$", r"^T\d{2,}$", r"^S\d{3,}$"))
GOAL_HEADINGS = ("Domain", "Logical", "Pack", "Optional", "Column", "Profiler", "Signals", "Relationships", "Goal")
_QUOTE_CHARS = "\"“”"


def load_findings(settings: Settings, run_id: str) -> dict[str, Any]:
    path = settings.storage_root / "findings" / f"run_id={run_id}" / "findings.json"
    return json.loads(path.read_text(encoding="utf-8"))


def _locate(inv: Inventory, item: Mapping[str, Any]) -> str:
    if item.get("column"):
        return inv.column_id(item["source_file"], item["table"], item["column"]) or "?"
    return inv.table_id(item["source_file"], item["table"]) or "?"


class PlannerTools(ProfileTools):
    """Profile tools plus the profiler findings and the rule pack."""

    def __init__(self, profile: Mapping[str, Any], findings: Mapping[str, Any], pack: RulePack) -> None:
        super().__init__(profile)
        self.findings, self.pack = findings, pack

    def get_findings(self) -> Any:
        inv = self.inventory
        return self._cap({
            "column_roles": [{"id": _locate(inv, r), "role": r["inferred_role"]} for r in self.findings["column_roles"]],
            "findings": [
                {"id": _locate(inv, f), "signal_ids": f["signal_ids"], "issue_type": f["issue_type"],
                 "severity": f["severity"], "evidence": f["evidence"], "proposed_treatment": f["proposed_treatment"]}
                for f in self.findings["findings"]
            ],
        })

    def get_rule_pack_section(self, name: str) -> Any:
        if name not in PACK_SECTIONS:
            raise ValueError(f"unknown section {name!r}; use one of {list(PACK_SECTIONS)}")
        value = getattr(self.pack, name)
        if value is None:
            return None
        if isinstance(value, str):
            return self._cap(value)
        dump = (lambda v: v.model_dump(mode="json"))
        return self._cap({k: dump(v) for k, v in value.items()} if isinstance(value, dict)
                         else [dump(v) for v in value] if isinstance(value, list) else dump(value))

    def list_logical_fields(self) -> list[str]:
        return logical_fields(self.pack)

    def registry(self) -> ToolRegistry:
        registry = super().registry()
        registry.register(Tool("get_findings", "Profiler column roles and findings, addressed by ids.",
                               {"type": "object", "properties": {}}, self.get_findings))
        registry.register(Tool(
            "get_rule_pack_section", f"One section of the rule pack: {', '.join(PACK_SECTIONS)}.",
            {"type": "object", "properties": {"name": {"type": "string", "enum": list(PACK_SECTIONS)}},
             "required": ["name"]}, self.get_rule_pack_section))
        registry.register(Tool("list_logical_fields", "Every logical entity.field with role and type.",
                               {"type": "object", "properties": {}}, self.list_logical_fields))
        return registry


def logical_fields(pack: RulePack) -> list[str]:
    return [f"{e}.{n} {f.role.value} {f.type.value}" for e, ent in pack.entities.items() for n, f in ent.fields.items()]


def pack_summary(pack: RulePack) -> str:
    """The rule pack as shown to the model. Static, pack-authored text: sent unmasked and quotable as evidence."""
    policy = pack.approval_policy
    optional = ", ".join(f"{e}.{n}" for e, ent in pack.entities.items() for n, f in ent.fields.items() if f.optional)
    return (
        f"# Logical model (entity.field role type)\n{chr(10).join(logical_fields(pack))}\n\n"
        f"# Pack rules (id type fields -> reason code)\n{chr(10).join(_rule_line(r) for r in pack.rules)}\n\n"
        f"# Optional fields: {optional or 'none'} (code marks an optional or unsuppliable field absent; you do nothing)\n"
        f"Pack default unit (for sources without a unit column): {pack.default_unit or 'none'}\n\n"
        f"# Pack conventions\n{json.dumps([c.model_dump(mode='json') for c in pack.conventions])}\n"
        f"Reason codes: {', '.join(rc.code for rc in pack.reason_codes)}\n"
        f"Decisions of these kinds need human approval unless declared in the data: "
        f"{', '.join(k.value for k in policy.always_require_when_not_declared) or 'none'}"
    )


def _rule_line(rule: Any) -> str:
    return f"{rule.id} {rule.type} {' '.join(rule_fields(rule))} -> {rule.reason_code}"


def _facts(profile: Mapping[str, Any], inv: Inventory, column_id: str) -> str:
    """Short profile facts the planner needs for mappings: date formats and the values of tiny code columns."""
    stats = column_stats(profile, inv, column_id) or {}
    parts = []
    if stats.get("datetime_formats"):
        parts.append(f"formats={json.dumps(stats['datetime_formats'], ensure_ascii=False)}")
    top = stats.get("top_values", [])
    if 0 < stats.get("distinct_count", 0) <= LOW_CARDINALITY and not stats.get("sensitive") and top:
        parts.append("values=" + ", ".join(f"{v['value']!r}x{v['count']}" for v in top if "value" in v))
    return ("  " + " ".join(parts)) if parts else ""


def _relationships(profile: Mapping[str, Any], inv: Inventory) -> str:
    lines = []
    for r in profile.get("relationships", []):
        a, b = r["from"], r["to"]
        lines.append(f"{inv.column_id(a['source_file'], a['table'], a['column'])} -> "
                     f"{inv.column_id(b['source_file'], b['table'], b['column'])} "
                     f"(missing in target: {r.get('missing_in_b_count', 0)})")
    return "\n".join(lines) or "(none)"


def _findings_prompt(findings: Mapping[str, Any], inv: Inventory, profile: Mapping[str, Any]) -> str:
    roles = {_locate(inv, r): r["inferred_role"] for r in findings["column_roles"]}
    lines = [f"[{f['severity']}] {f['issue_type']} {_locate(inv, f)} signals={','.join(f['signal_ids']) or '-'}: "
             f"{f['evidence'][:200]} -> {f['proposed_treatment'][:100]}" for f in findings["findings"]]
    inventory = []
    for t in inv.tables:
        inventory.append(f"{t.id} {t.ref} rows={t.row_count}")
        inventory += [f"  {c.id} {c.column} {c.type_hint} role={roles.get(c.id, '?')}{_facts(profile, inv, c.id)}" for c in inv.columns if c.table_id == t.id]
    return ("\n".join(inventory) + "\n\n# Profiler findings\n" + "\n".join(lines or ["(none)"])
            + "\n\n# Relationships (column -> column)\n" + _relationships(profile, inv))


class PlannerAgent(Agent[PlannerOutput]):
    definition = "planner"
    output_model = PlannerOutput
    max_retries = 2

    def build_goal(self, context: Mapping[str, Any]) -> str:
        pack: RulePack = context["pack"]
        inv = Inventory(context["profile"])
        return (
            f"# Domain brief\n{pack.domain_brief.strip()}\n\n"
            f"{pack_summary(pack)}\n\n"
            f"# Column inventory (tables T##, columns C###)\n{_findings_prompt(context['findings'], inv, context['profile'])}\n\n"
            f"# Signals (already accounted for in the findings; for reference)\n{signals_prompt(detect_signals(context['profile']), inv)}\n\n"
            "# Goal\nEverything needed is above; answer in your first step unless a detail is genuinely unclear. "
            "Produce the pipeline specification: one source per table, rule bindings and decisions, using ids only. "
            "Quote evidence only from the domain brief or the rule pack summary, exactly as written, without altering it."
        )

    def trusted_static(self, context: Mapping[str, Any]) -> Iterable[str]:
        pack: RulePack = context["pack"]
        return [pack.domain_brief.strip(), pack_summary(pack)]

    def tools(self, context: Mapping[str, Any]) -> ToolRegistry:
        return PlannerTools(context["profile"], context["findings"], context["pack"]).registry()

    def identifiers(self, context: Mapping[str, Any]) -> Iterable[str]:
        pack: RulePack = context["pack"]
        inv = Inventory(context["profile"])
        names = _identifiers(context["profile"]) | {t.ref for t in inv.tables}
        for entity, ent in pack.entities.items():
            names.add(entity)
            names.update(ent.fields)
            names.update(f"{entity}.{f}" for f in ent.fields)
        names.update(GOAL_HEADINGS)
        for f in context["profile"]["files"]:  # date formats must reach the model unmasked
            for table in f["tables"].values():
                for stats in table["columns"].values():
                    names.update(stats.get("datetime_formats", {}))
        names.update(r.id for r in pack.rules)
        names.update(rc.code for rc in pack.reason_codes)
        return names

    def validate(self, output: PlannerOutput, context: Mapping[str, Any]) -> None:
        problems = validate_plan(output, context["profile"], context["pack"], context.get("findings"))
        if problems:
            raise PlanRejected(problems)


def _value_blob(profile: Mapping[str, Any], inv: Inventory, target: str) -> str | None:
    if target in inv.column_by_id:
        stats = column_stats(profile, inv, target)
        return json.dumps(stats, ensure_ascii=False, default=str)
    table = inv.table_by_id.get(target)
    if table is None:
        return None
    for f in profile["files"]:
        if f["file_name"] == table.source_file:
            return json.dumps({"table": f["tables"][table.table], "file": f.get("observations")},
                              ensure_ascii=False, default=str)
    return None


def quote_corpus(pack: RulePack) -> tuple[str, str, str]:
    """Texts a quoted evidence may come from: domain brief, rule_pack.yaml and the pack summary the model saw."""
    return pack.domain_brief, pack.source_text, pack_summary(pack)


def _check_evidence(draft: Any, profile: Mapping[str, Any], pack: RulePack, inv: Inventory,
                    signals: set[str]) -> list[str]:
    problems: list[str] = []
    where = f"decision {draft.id}"
    if not draft.evidence_refs:
        return [f"{where}: evidence_refs is empty"]
    quotes = values = 0
    for ref in draft.evidence_refs:
        ref = ref.strip()
        if ref.startswith("value:"):
            target, _, text = ref[len("value:"):].partition("=")
            blob = _value_blob(profile, inv, target.strip())
            if blob is None:
                problems.append(f"{where}: value reference to unknown id {target!r}")
            elif not text or not (text in blob or json.dumps(text, ensure_ascii=False)[1:-1] in blob):
                problems.append(f"{where}: value {text!r} does not occur in the profile of {target.strip()}")
            else:
                values += 1
        elif ref[:1] in _QUOTE_CHARS:
            quotes += 1
            if not is_verbatim(ref, *quote_corpus(pack)):
                problems.append(f"{where}: quote {ref[:80]!r} is not in the domain brief, the rule pack file or the "
                                "rule pack summary; copy a sentence exactly as written there, or use evidence_kind "
                                "inferred with column ids instead")
        elif _ID_COLUMN.match(ref):
            if ref not in inv.column_by_id:
                problems.append(f"{where}: unknown column id {ref!r}")
        elif _ID_TABLE.match(ref):
            if ref not in inv.table_by_id:
                problems.append(f"{where}: unknown table id {ref!r}")
        elif _ID_SIGNAL.match(ref):
            if ref not in signals:
                problems.append(f"{where}: unknown signal id {ref!r}")
        else:
            problems.append(f"{where}: unrecognised evidence ref {ref!r} (use C###, T##, S###, a quote or value:<id>=<text>)")
    if draft.evidence_kind is EvidenceKind.DECLARED_IN_DATA and not values:
        problems.append(f"{where}: declared_in_data needs a value:<id>=<text> reference found in the profile")
    if draft.evidence_kind is EvidenceKind.STATED_IN_DOMAIN_BRIEF and not quotes:
        problems.append(f"{where}: stated_in_domain_brief needs a verbatim quote in double quotes")
    return problems


_BASIS_WORDS = re.compile(r"(?<![a-z])(start|end|begin|beginning|ending)(?![a-z])", re.IGNORECASE)  # also interval_start
MAX_BASIS_DISTINCT = 5
LOW_CARDINALITY = 5
_ROLE_GROUPS = ({"entity_id", "reference_key"},)


class PlanRejected(ValueError):
    """Plan problems; ``problem_count`` is the full count (the message lists at most MAX_PROBLEMS_REPORTED)."""

    def __init__(self, problems: list[str]) -> None:
        super().__init__("; ".join(problems[:MAX_PROBLEMS_REPORTED]))
        self.problem_count = len(problems)


def column_roles(findings: Mapping[str, Any] | None, inv: Inventory) -> dict[str, str]:
    """Profiler role per column id (empty when no findings are available)."""
    return {_locate(inv, r): r["inferred_role"] for r in (findings or {}).get("column_roles", [])}


def _role_matches(field_role: str, column_role: str | None) -> bool:
    if column_role is None:
        return False
    return field_role == column_role or any({field_role, column_role} <= group for group in _ROLE_GROUPS)


def _basis_columns(profile: Mapping[str, Any], inv: Inventory, table_id: str) -> list[str]:
    """Low-cardinality columns whose values name an interval start or end: the data declares its timestamp basis."""
    found = []
    for c in inv.columns:
        if c.table_id != table_id:
            continue
        stats = column_stats(profile, inv, c.id) or {}
        values = [str(v.get("value", "")) for v in stats.get("top_values", [])]
        if 0 < stats.get("distinct_count", 0) <= MAX_BASIS_DISTINCT and values and all(
                _BASIS_WORDS.search(v) for v in values):
            found.append(c.id)
    return found


def effective_absent(
    source: Any, pack: RulePack, roles: Mapping[str, str], inv: Inventory
) -> tuple[list[str], list[str]]:
    """(absent fields, unresolved fields) of a source. Code, not the agent, marks a field absent when the pack
    declares it optional, the agent listed it, or no unmapped column of the table has a matching role."""
    entity = pack.entities[source.entity]
    mapped = {m.field for m in source.mappings}
    taken = {m.column_id for m in source.mappings}
    spare = [c.id for c in inv.columns if c.table_id == source.table_id and c.id not in taken]
    absent, unresolved = [], []
    for name, f in entity.fields.items():
        ref = f"{source.entity}.{name}"
        if ref in mapped:
            continue
        candidates = [c for c in spare if _role_matches(f.role.value, roles.get(c))]
        if f.optional or ref in source.absent_fields or not candidates:
            absent.append(ref)
        else:
            unresolved.append(f"{ref} (unmapped column(s) with role {f.role.value}: {', '.join(candidates)})")
    return absent, unresolved


def _declaration_problems(source: Any, output: PlannerOutput, profile: Mapping[str, Any], pack: RulePack,
                          inv: Inventory, absent: list[str]) -> list[str]:
    """Timestamp and unit columns need a decision; a declaration in the data forces declared_in_data evidence."""
    problems: list[str] = []
    where = f"source {source.table_id}"
    by_kind = lambda kind: [d for d in output.decisions if d.kind is kind]  # noqa: E731
    basis = _basis_columns(profile, inv, source.table_id)
    for m in source.mappings:
        entity, _, name = m.field.partition(".")
        field = pack.entities[entity].fields.get(name) if entity in pack.entities else None
        if field is None:
            continue
        if field.role is FieldRole.UNIT:
            ok = [d for d in by_kind(DecisionKind.UNIT_HANDLING)
                  if d.evidence_kind is EvidenceKind.DECLARED_IN_DATA and cites(d, m.column_id, with_value=True)]
            if not ok:
                problems.append(f"{where}: add a unit_handling decision with evidence_kind declared_in_data and "
                                f"evidence_refs [\"{m.column_id}\", \"value:{m.column_id}=<a value of that column>\"] "
                                f"because {m.column_id} declares the unit ({m.field})")
        if field.role is FieldRole.EVENT_TIMESTAMP:
            cited = [d for d in by_kind(DecisionKind.TIMESTAMP_SEMANTICS) if cites(d, m.column_id)]
            if not cited:
                problems.append(f"{where}: add a timestamp_semantics decision with {m.column_id} in evidence_refs "
                                f"({m.field}); needed even when no shift is applied")
            for b in basis:
                if cited and not any(d.evidence_kind is EvidenceKind.DECLARED_IN_DATA and cites(d, b, True)
                                     for d in cited):
                    problems.append(f"{where}: {b} declares the timestamp basis; set evidence_kind declared_in_data on "
                                    f"the timestamp_semantics decision of {m.column_id} and add evidence_refs "
                                    f"\"value:{b}=<a value of that column>\"")
    if pack.default_unit:
        for ref in absent:
            entity, _, name = ref.partition(".")
            if pack.entities[entity].fields[name].role is FieldRole.UNIT:
                ok = [d for d in by_kind(DecisionKind.UNIT_HANDLING)
                      if d.evidence_kind is EvidenceKind.STATED_IN_DOMAIN_BRIEF and cites(d, source.table_id)]
                if not ok:
                    problems.append(
                        f"{where}: no column declares the unit ({ref} is absent); add a unit_handling decision "
                        f"choosing the pack default unit {pack.default_unit}, evidence_kind stated_in_domain_brief, "
                        f"evidence_refs [\"{source.table_id}\", a verbatim quote such as \"default_unit: "
                        f"{pack.default_unit}\" from the rule pack]")
    return problems


def validate_plan(
    output: PlannerOutput, profile: Mapping[str, Any], pack: RulePack, findings: Mapping[str, Any] | None = None
) -> list[str]:
    """Every deterministic check on a plan; returns prescriptive problems (empty when valid)."""
    inv = Inventory(profile)
    roles = column_roles(findings, inv)
    problems: list[str] = []
    valid_cols = f"valid column ids are {inv.id_range()}"
    mapped: dict[str, set[str]] = {}  # logical field -> column ids that carry it
    entities_present: set[str] = set()

    tables = [s.table_id for s in output.sources]
    for tid in tables:
        if tid not in inv.table_by_id:
            problems.append(f"sources: remove the entry with unknown table_id {tid!r} (valid: {inv.tables[0].id}..{inv.tables[-1].id})")
    for t in inv.tables:
        if tables.count(t.id) == 0:
            problems.append(f"sources: add an entry with table_id {t.id} ({t.ref}); entity may be null if unused")
        elif tables.count(t.id) > 1:
            problems.append(f"sources: table {t.id} appears {tables.count(t.id)} times; keep one entry")

    decisions: dict[str, Any] = {}
    for d in output.decisions:
        if d.id in decisions:
            problems.append(f"decisions: id {d.id} is used twice; renumber the decisions D01, D02, ...")
        decisions[d.id] = d
        if not d.chosen.strip() or not d.summary.strip():
            problems.append(f"decision {d.id}: fill in summary and chosen")
        if d.chosen in d.alternatives:
            problems.append(f"decision {d.id}: remove the chosen option from its alternatives")

    interval = pack.interval_minutes
    absent_by_source: dict[str, list[str]] = {}
    for s in output.sources:
        table = inv.table_by_id.get(s.table_id)
        where = f"source {s.table_id}"
        if table is None:
            continue
        if s.entity is None:
            if s.mappings:
                problems.append(f"{where}: entity is null but mappings are given; set entity or remove the mappings")
            continue
        if s.entity not in pack.entities:
            problems.append(f"{where}: set entity to one of {list(pack.entities)} (got {s.entity!r})")
            continue
        entities_present.add(s.entity)
        fields = {f"{s.entity}.{n}" for n in pack.entities[s.entity].fields}
        cols_seen: set[str] = set()
        fields_seen: set[str] = set()
        for m in s.mappings:
            col = inv.column_by_id.get(m.column_id)
            if col is None:
                problems.append(f"{where}: mapping uses unknown column_id {m.column_id!r}; {valid_cols}")
                continue
            if col.table_id != s.table_id:
                problems.append(f"{where}: move the mapping of {m.column_id} to the source of {col.table_id}")
            if m.field not in fields:
                problems.append(f"{where}: {m.field!r} is not a field of entity {s.entity}; use one of {sorted(fields)}")
            if m.column_id in cols_seen or m.field in fields_seen:
                problems.append(f"{where}: keep one mapping for column {m.column_id} / field {m.field}")
            cols_seen.add(m.column_id)
            fields_seen.add(m.field)
            mapped.setdefault(m.field, set()).add(m.column_id)
        for absent in s.absent_fields:
            if absent not in fields:
                problems.append(f"{where}: remove absent field {absent!r}; it is not a field of entity {s.entity}")
            if absent in fields_seen:
                problems.append(f"{where}: {absent} is both mapped and listed absent; remove it from absent_fields")
        absent, unresolved = effective_absent(s, pack, roles, inv)
        absent_by_source[s.table_id] = absent
        if unresolved:
            problems.append(f"{where}: map these fields (or list them in absent_fields if the table truly lacks "
                            f"them): {'; '.join(unresolved)}")

        for t in s.transformations:
            tw = f"{where} {t.op.value} on {t.column_id}"
            stats = column_stats(profile, inv, t.column_id)
            if stats is None:
                problems.append(f"{where}: transformation uses unknown column_id {t.column_id!r}; {valid_cols}")
                continue
            if inv.column_by_id[t.column_id].table_id != s.table_id:
                problems.append(f"{tw}: {t.column_id} is not a column of {s.table_id}; move the transformation")
            if t.op is TransformOp.PARSE_DATETIME:
                detected = list(stats.get("datetime_formats", {}))
                if t.format not in detected:
                    problems.append(f"{tw}: set format to one of the formats detected for {t.column_id}: {detected} "
                                    f"(one parse_datetime per format)")
            if t.op is TransformOp.SHIFT_INTERVAL:
                if not interval:
                    problems.append(f"{tw}: remove it; the rule pack declares no interval_minutes")
                elif not t.minutes or t.minutes % interval:
                    problems.append(f"{tw}: set minutes to a non-zero multiple of {interval} (got {t.minutes})")
            if t.op is TransformOp.UNIT_CONVERT and t.unit_source and t.unit_source not in inv.column_by_id:
                problems.append(f"{tw}: unit_source {t.unit_source!r} is unknown; use the column that declares the "
                                f"unit ({valid_cols}) or null")
            if t.op is TransformOp.RENAME_VARIANT and t.canonical_column_id not in inv.column_by_id:
                problems.append(f"{tw}: canonical_column_id {t.canonical_column_id!r} is unknown; {valid_cols}")
            if t.op is TransformOp.FLAG and pack.reason_code(t.reason_code or "") is None:
                problems.append(f"{tw}: reason_code {t.reason_code!r} is not in the pack; use one of "
                                f"{[rc.code for rc in pack.reason_codes]}")
            kinds = OP_DECISION_KINDS.get(t.op)
            link = linked_decision(output.decisions, t)
            if kinds and link is None and t.op is not TransformOp.PARSE_DATETIME:
                kind = sorted(k.value for k in kinds)[0]
                problems.append(f"{tw}: add a {kind} decision with {' or '.join(link_targets(t))} in evidence_refs; "
                                "transformations are linked to decisions by column id and kind, not by decision id")
            if t.op is TransformOp.UNIT_CONVERT and not t.unit_source and link is not None \
                    and link.evidence_kind is EvidenceKind.DECLARED_IN_DATA:
                problems.append(f"{tw}: no unit_source is given, so decision {link.id} cannot be declared_in_data; "
                                f"set unit_source to the declaring column or use stated_in_domain_brief/inferred")

    for s in output.sources:
        if s.entity in pack.entities and s.table_id in inv.table_by_id:
            problems += _declaration_problems(s, output, profile, pack, inv, absent_by_source.get(s.table_id, []))

    bound: set[str] = set()
    for b in output.rule_bindings:
        rule = pack.rule(b.rule_id)
        where = f"rule_binding {b.rule_id}"
        if rule is None:
            problems.append(f"rule_bindings: remove unknown rule id {b.rule_id!r}; rules are {[r.id for r in pack.rules]}")
            continue
        if b.rule_id in bound:
            problems.append(f"{where}: bound twice; keep one entry")
        bound.add(b.rule_id)
        refs = rule_fields(rule)
        for field, ids in b.columns.items():
            if field not in refs:
                problems.append(f"{where}: remove {field!r}; the rule's fields are {refs}")
            for cid in ids:
                if cid not in inv.column_by_id:
                    problems.append(f"{where}: unknown column id {cid!r} for {field}; {valid_cols}")
                elif cid not in mapped.get(field, set()):
                    problems.append(f"{where}: {cid} is not mapped to {field}; use one of {sorted(mapped.get(field, set()))}")
        for field in refs:
            if field.partition(".")[0] in entities_present and not b.columns.get(field):
                problems.append(f"{where}: add columns for {field} (mapped columns: {sorted(mapped.get(field, set()))})")
    for rule in pack.rules:
        if rule.entity in entities_present and rule.id not in bound:
            need = {f: sorted(mapped.get(f, set())) for f in rule_fields(rule) if f.partition(".")[0] in entities_present}
            problems.append(f"rule_bindings: add an entry for rule {rule.id} with columns {json.dumps(need)}")

    signals = {s.id for s in detect_signals(profile)}
    for d in output.decisions:
        problems += _check_evidence(d, profile, pack, inv, signals)
    return problems


def build_spec(output: PlannerOutput, run_id: str, pack: RulePack, profile: Mapping[str, Any],
               findings: Mapping[str, Any] | None = None) -> PipelineSpec:
    inv = Inventory(profile)
    roles = column_roles(findings, inv)
    sources = []
    for s in output.sources:  # code marks absent fields; the agent does not have to
        absent = effective_absent(s, pack, roles, inv)[0] if s.entity in pack.entities else []
        sources.append(s.model_copy(update={"absent_fields": absent}))
    return PipelineSpec(
        run_id=run_id, rule_pack=pack.metadata.name,
        targets=sorted({s.entity for s in output.sources if s.entity}),
        sources=sources, rule_bindings=output.rule_bindings,
        decisions=score_plan(output, pack, profile, inv),
    )


@dataclass(frozen=True)
class PlannerAgentResult:
    run_id: str
    spec: PipelineSpec
    spec_path: Path
    approval_ids: dict[str, int]
    tokens: int
    steps: int


def spec_path(settings: Settings, run_id: str, approved: bool = False) -> Path:
    name = "pipeline_spec.approved.json" if approved else "pipeline_spec.json"
    return settings.storage_root / "spec" / f"run_id={run_id}" / name


def run_planner_agent(
    llm: GuardedLLM, settings: Settings, run_id: str, on_step: Callable[[dict[str, Any]], None] | None = None
) -> PlannerAgentResult:
    """Run the Planner for ``run_id``: save the draft spec and open approval requests."""
    profile = load_profile(settings, run_id)
    findings = load_findings(settings, run_id)
    pack = load_rule_pack(settings.project_root / "rulepacks" / profile["rule_pack"])
    try:
        run = PlannerAgent(llm, on_step=on_step).run({"profile": profile, "findings": findings, "pack": pack})
    except AgentOutputError as exc:
        exc.debug_path = write_debug_transcript(settings.storage_root, run_id, PlannerAgent.definition, exc)  # type: ignore[attr-defined]
        raise
    spec = build_spec(run.output, run_id, pack, profile, findings)
    path = spec_path(settings, run_id)
    path.parent.mkdir(parents=True, exist_ok=True)
    document = {"generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
                **resolve_spec(spec, Inventory(profile))}
    path.write_text(json.dumps(document, indent=2, ensure_ascii=False), encoding="utf-8")
    approvals = {}
    for d in spec.pending_decisions():
        approvals[d.id] = llm.ops.create_approval_request(
            llm.dsn, run_id, d.id, d.summary, d.evidence_refs + d.reasons,
            {"chosen": d.chosen, "tier": d.tier.value, "kind": d.kind.value}, d.alternatives)
    auto = [d for d in spec.decisions if not d.approval_required]
    if auto:
        llm.ops.log_agent_action(
            llm.dsn, run_id, PlannerAgent.definition, "auto_accepted_decisions",
            {"decisions": {d.id: d.reasons[-1] for d in auto}}, "ok")
    llm.ops.log_agent_action(
        llm.dsn, run_id, PlannerAgent.definition, "save_spec",
        {"path": str(path), "decisions": len(spec.decisions), "approvals": len(approvals),
         "steps": run.steps, "tokens": run.tokens}, "ok")
    return PlannerAgentResult(run_id, spec, path, approvals, run.tokens, run.steps)
