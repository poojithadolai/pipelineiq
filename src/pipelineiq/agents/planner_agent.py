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
from pipelineiq.profile_signals import detect_signals

from pipelineiq.rulepack import DecisionKind, EvidenceKind, FieldRole, RulePack, load_rule_pack, rule_fields
from pipelineiq.settings import Settings
from pipelineiq.spec import (
    OP_DECISION_KINDS,
    PipelineSpec,
    PlannerOutput,
    TransformOp,
    resolve_spec,
)

PACK_SECTIONS = ("entities", "conventions", "reason_codes", "rules", "aggregates", "approval_policy", "domain_brief")
_ID_COLUMN, _ID_TABLE, _ID_SIGNAL = (re.compile(p) for p in (r"^C\d{3,}$", r"^T\d{2,}$", r"^S\d{3,}$"))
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


def _rule_line(rule: Any) -> str:
    return f"{rule.id} {rule.type} {' '.join(rule_fields(rule))} -> {rule.reason_code}"


def _findings_prompt(findings: Mapping[str, Any], inv: Inventory) -> str:
    roles = {_locate(inv, r): r["inferred_role"] for r in findings["column_roles"]}
    lines = [f"[{f['severity']}] {f['issue_type']} {_locate(inv, f)} signals={','.join(f['signal_ids']) or '-'}: "
             f"{f['evidence'][:200]} -> {f['proposed_treatment'][:100]}" for f in findings["findings"]]
    inventory = []
    for t in inv.tables:
        inventory.append(f"{t.id} {t.ref} rows={t.row_count}")
        inventory += [f"  {c.id} {c.column} {c.type_hint} role={roles.get(c.id, '?')}" for c in inv.columns if c.table_id == t.id]
    return "\n".join(inventory) + "\n\n# Profiler findings\n" + "\n".join(lines or ["(none)"])


class PlannerAgent(Agent[PlannerOutput]):
    definition = "planner"
    output_model = PlannerOutput

    def build_goal(self, context: Mapping[str, Any]) -> str:
        pack: RulePack = context["pack"]
        inv = Inventory(context["profile"])
        policy = pack.approval_policy
        return (
            f"# Domain brief\n{pack.domain_brief.strip()}\n\n"
            f"# Logical model (entity.field role type)\n{chr(10).join(logical_fields(pack))}\n\n"
            f"# Pack rules (id type fields -> reason code)\n{chr(10).join(_rule_line(r) for r in pack.rules)}\n\n"
            f"# Pack conventions\n{json.dumps([c.model_dump(mode='json') for c in pack.conventions])}\n"
            f"Reason codes: {', '.join(rc.code for rc in pack.reason_codes)}\n"
            f"Decisions of these kinds need human approval unless declared in the data: "
            f"{', '.join(k.value for k in policy.always_require_when_not_declared) or 'none'}\n\n"
            f"# Column inventory (tables T##, columns C###)\n{_findings_prompt(context['findings'], inv)}\n\n"
            "# Goal\nProduce the pipeline specification: one source per table, rule bindings and decisions, using ids only."
        )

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
        names.update(r.id for r in pack.rules)
        names.update(rc.code for rc in pack.reason_codes)
        return names

    def validate(self, output: PlannerOutput, context: Mapping[str, Any]) -> None:
        problems = validate_plan(output, context["profile"], context["pack"])
        if problems:
            raise ValueError("; ".join(problems[:MAX_PROBLEMS_REPORTED]))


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
            if not is_verbatim(ref.strip(_QUOTE_CHARS), pack.domain_brief, pack.source_text):
                problems.append(f"{where}: quote is not verbatim in the domain brief or rule pack: {ref[:80]!r}")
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


_BASIS_WORDS = re.compile(r"\b(start|end|begin|beginning|ending)\b", re.IGNORECASE)
MAX_BASIS_DISTINCT = 5


def _cites(draft: Any, column_id: str, with_value: bool = False) -> bool:
    refs = [r.strip() for r in draft.evidence_refs]
    return any(r.startswith(f"value:{column_id}=") for r in refs) or (not with_value and column_id in refs)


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


def _declaration_problems(source: Any, output: PlannerOutput, profile: Mapping[str, Any], pack: RulePack,
                          inv: Inventory) -> list[str]:
    """Timestamp and unit columns need a decision; a declaration in the data forces declared_in_data evidence."""
    problems: list[str] = []
    where = f"source {source.table_id}"
    by_kind = lambda kind: [d for d in output.decisions if d.kind is kind]  # noqa: E731
    basis = _basis_columns(profile, inv, source.table_id)
    for m in source.mappings:
        entity, _, name = m.field.partition(".")
        field = pack.entities.get(entity).fields.get(name) if entity in pack.entities else None
        if field is None:
            continue
        if field.role is FieldRole.UNIT:
            ok = [d for d in by_kind(DecisionKind.UNIT_HANDLING)
                  if d.evidence_kind is EvidenceKind.DECLARED_IN_DATA and _cites(d, m.column_id, with_value=True)]
            if not ok:
                problems.append(f"{where}: column {m.column_id} declares the unit ({m.field}); add a unit_handling "
                                f"decision with evidence_kind declared_in_data citing value:{m.column_id}=<a real value>")
        if field.role is FieldRole.EVENT_TIMESTAMP:
            cited = [d for d in by_kind(DecisionKind.TIMESTAMP_SEMANTICS) if _cites(d, m.column_id)]
            if not cited:
                problems.append(f"{where}: add a timestamp_semantics decision citing {m.column_id} ({m.field}), "
                                "even when no shift is needed")
            for b in basis:
                if cited and not any(d.evidence_kind is EvidenceKind.DECLARED_IN_DATA and _cites(d, b, True)
                                     for d in cited):
                    problems.append(f"{where}: column {b} declares the timestamp basis; the timestamp_semantics "
                                    f"decision for {m.column_id} must be declared_in_data and cite value:{b}=<a real value>")
    return problems


def validate_plan(output: PlannerOutput, profile: Mapping[str, Any], pack: RulePack) -> list[str]:
    """Every deterministic check on a plan; returns the list of problems (empty when valid)."""
    inv = Inventory(profile)
    problems: list[str] = []
    valid_cols = f"valid column ids are {inv.id_range()}"
    mapped: dict[str, set[str]] = {}  # logical field -> column ids that carry it
    entities_present: set[str] = set()

    tables = [s.table_id for s in output.sources]
    for tid in tables:
        if tid not in inv.table_by_id:
            problems.append(f"sources: unknown table_id {tid!r}")
    for t in inv.tables:
        if tables.count(t.id) != 1:
            problems.append(f"sources: table {t.id} must appear exactly once (found {tables.count(t.id)})")

    decisions = {}
    for d in output.decisions:
        if d.id in decisions:
            problems.append(f"decisions: duplicate id {d.id}")
        decisions[d.id] = d
        if not d.chosen.strip() or not d.summary.strip():
            problems.append(f"decision {d.id}: summary and chosen must not be empty")
        if d.chosen in d.alternatives:
            problems.append(f"decision {d.id}: chosen also listed as an alternative")

    interval = pack.interval_minutes
    for s in output.sources:
        table = inv.table_by_id.get(s.table_id)
        where = f"source {s.table_id}"
        if table is None:
            continue
        if s.entity is None:
            if s.mappings or s.absent_fields:
                problems.append(f"{where}: entity is null but mappings or absent_fields are given")
            continue
        if s.entity not in pack.entities:
            problems.append(f"{where}: unknown entity {s.entity!r}; entities are {list(pack.entities)}")
            continue
        entities_present.add(s.entity)
        fields = {f"{s.entity}.{n}" for n in pack.entities[s.entity].fields}
        cols_seen: set[str] = set()
        fields_seen: set[str] = set()
        for m in s.mappings:
            col = inv.column_by_id.get(m.column_id)
            if col is None:
                problems.append(f"{where}: unknown column_id {m.column_id!r} ({valid_cols})")
                continue
            if col.table_id != s.table_id:
                problems.append(f"{where}: column {m.column_id} belongs to {col.table_id}, not this table")
            if m.field not in fields:
                problems.append(f"{where}: field {m.field!r} is not a field of entity {s.entity}")
            if m.column_id in cols_seen or m.field in fields_seen:
                problems.append(f"{where}: column {m.column_id} or field {m.field} is mapped more than once")
            cols_seen.add(m.column_id)
            fields_seen.add(m.field)
            mapped.setdefault(m.field, set()).add(m.column_id)
        for absent in s.absent_fields:
            if absent not in fields:
                problems.append(f"{where}: absent field {absent!r} is not a field of entity {s.entity}")
            if absent in fields_seen:
                problems.append(f"{where}: field {absent} is both mapped and absent")
        unaccounted = sorted(fields - fields_seen - set(s.absent_fields))
        if unaccounted:
            problems.append(f"{where}: fields neither mapped nor declared absent: {unaccounted}")

        for t in s.transformations:
            tw = f"{where} {t.op.value} {t.column_id}"
            stats = column_stats(profile, inv, t.column_id)
            if stats is None:
                problems.append(f"{where}: transformation on unknown column_id {t.column_id!r} ({valid_cols})")
                continue
            if inv.column_by_id[t.column_id].table_id != s.table_id:
                problems.append(f"{tw}: column is not in this table")
            if t.op is TransformOp.PARSE_DATETIME:
                detected = list(stats.get("datetime_formats", {}))
                if t.format not in detected:
                    problems.append(f"{tw}: format {t.format!r} not detected for the column (detected: {detected})")
            if t.op is TransformOp.SHIFT_INTERVAL:
                if not interval:
                    problems.append(f"{tw}: the rule pack declares no interval_minutes")
                elif not t.minutes or t.minutes % interval:
                    problems.append(f"{tw}: minutes {t.minutes} must be a non-zero multiple of {interval}")
            if t.op is TransformOp.UNIT_CONVERT:
                if t.unit_source and t.unit_source not in inv.column_by_id:
                    problems.append(f"{tw}: unknown unit_source {t.unit_source!r} ({valid_cols})")
                if not t.unit_source:
                    linked = decisions.get(t.decision_id or "")
                    if linked is None or linked.evidence_kind is not EvidenceKind.INFERRED:
                        problems.append(f"{tw}: without a declared unit_source the linked decision must have "
                                        "evidence_kind inferred")
            if t.op is TransformOp.RENAME_VARIANT and t.canonical_column_id not in inv.column_by_id:
                problems.append(f"{tw}: unknown canonical_column_id {t.canonical_column_id!r} ({valid_cols})")
            if t.op is TransformOp.FLAG and pack.reason_code(t.reason_code or "") is None:
                problems.append(f"{tw}: unknown reason code {t.reason_code!r}")
            kinds = OP_DECISION_KINDS.get(t.op)
            if t.decision_id is not None:
                linked = decisions.get(t.decision_id)
                if linked is None:
                    problems.append(f"{tw}: unknown decision_id {t.decision_id!r}")
                elif kinds and linked.kind not in kinds:
                    problems.append(f"{tw}: decision {t.decision_id} has kind {linked.kind.value}; "
                                    f"expected one of {sorted(k.value for k in kinds)}")
            elif kinds and t.op is not TransformOp.PARSE_DATETIME:
                problems.append(f"{tw}: decision_id is required")

    for s in output.sources:
        if s.entity in pack.entities and s.table_id in inv.table_by_id:
            problems += _declaration_problems(s, output, profile, pack, inv)

    bound: set[str] = set()
    for b in output.rule_bindings:
        rule = pack.rule(b.rule_id)
        where = f"rule_binding {b.rule_id}"
        if rule is None:
            problems.append(f"rule_bindings: unknown rule id {b.rule_id!r}")
            continue
        if b.rule_id in bound:
            problems.append(f"{where}: bound more than once")
        bound.add(b.rule_id)
        refs = rule_fields(rule)
        for field, ids in b.columns.items():
            if field not in refs:
                problems.append(f"{where}: {field!r} is not a field of the rule (fields: {refs})")
            for cid in ids:
                if cid not in inv.column_by_id:
                    problems.append(f"{where}: unknown column id {cid!r} ({valid_cols})")
                elif cid not in mapped.get(field, set()):
                    problems.append(f"{where}: column {cid} is not mapped to {field} in any source")
        for field in refs:
            if field.partition(".")[0] in entities_present and not b.columns.get(field):
                problems.append(f"{where}: no columns bound for {field}")
    for rule in pack.rules:
        if rule.entity in entities_present and rule.id not in bound:
            problems.append(f"rule_bindings: rule {rule.id} (entity {rule.entity} is present) is not bound")

    signals = {s.id for s in detect_signals(profile)}
    for d in output.decisions:
        problems += _check_evidence(d, profile, pack, inv, signals)
    return problems


def build_spec(output: PlannerOutput, run_id: str, pack: RulePack, profile: Mapping[str, Any]) -> PipelineSpec:
    inv = Inventory(profile)
    return PipelineSpec(
        run_id=run_id, rule_pack=pack.metadata.name,
        targets=sorted({s.entity for s in output.sources if s.entity}),
        sources=output.sources, rule_bindings=output.rule_bindings,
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
    spec = build_spec(run.output, run_id, pack, profile)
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
    llm.ops.log_agent_action(
        llm.dsn, run_id, PlannerAgent.definition, "save_spec",
        {"path": str(path), "decisions": len(spec.decisions), "approvals": len(approvals),
         "steps": run.steps, "tokens": run.tokens}, "ok")
    return PlannerAgentResult(run_id, spec, path, approvals, run.tokens, run.steps)
