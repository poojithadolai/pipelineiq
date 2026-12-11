"""Profiler agent: explores the deterministic profile through tools and returns column roles and findings.

The goal holds the domain brief, a column inventory with ids, and all deterministic signals; the model
answers with ids only. Tools over ``profile.json`` serve confirmation of signals and ambiguous columns. Instructions live in
``definitions/profiler.md``. Deterministic checks reject roles or findings naming anything the profile
does not contain and require a role for every profiled column.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import Any

from pydantic import BaseModel

from pipelineiq.agents.base import Agent, Tool, ToolRegistry, write_debug_transcript
from pipelineiq.evidence import is_verbatim, quotes_in
from pipelineiq.guarded_llm import AgentOutputError, GuardedLLM
from pipelineiq.profile_inventory import Inventory
from pipelineiq.profile_signals import detect_signals, signals_prompt
from pipelineiq.readers import LINEAGE_COLUMNS
from pipelineiq.rulepack import FieldRole, load_rule_pack
from pipelineiq.settings import Settings

MAX_SAMPLE_ROWS = 5
MAX_PROBLEMS_REPORTED = 25


class InferredRole(StrEnum):
    ENTITY_ID = FieldRole.ENTITY_ID.value
    EVENT_TIMESTAMP = FieldRole.EVENT_TIMESTAMP.value
    MEASUREMENT = FieldRole.MEASUREMENT.value
    UNIT = FieldRole.UNIT.value
    STATUS = FieldRole.STATUS.value
    FREE_TEXT = FieldRole.FREE_TEXT.value
    PERSONAL_DATA = FieldRole.PERSONAL_DATA.value
    REFERENCE_KEY = FieldRole.REFERENCE_KEY.value
    OTHER = "other"


class IssueType(StrEnum):
    WHITESPACE_PADDING = "whitespace_padding"
    MIXED_UNITS = "mixed_units"
    TIMESTAMP_SEMANTICS = "timestamp_semantics"
    SCHEMA_DRIFT = "schema_drift"
    MIXED_DATE_FORMATS = "mixed_date_formats"
    INVALID_DATES = "invalid_dates"
    DUPLICATE_KEYS = "duplicate_keys"
    CONFLICTING_DUPLICATES = "conflicting_duplicates"
    MISSING_VALUES = "missing_values"
    OUTLIER_CANDIDATES = "outlier_candidates"
    ORPHAN_REFERENCES = "orphan_references"
    SENSITIVE_DATA = "sensitive_data"
    OTHER = "other"


class Severity(StrEnum):
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"


MIN_DISMISSAL_REASON_CHARS = 20


class ColumnRoleAssignment(BaseModel):
    column_id: str
    inferred_role: InferredRole
    rationale: str


class Finding(BaseModel):
    signal_ids: list[str] = []
    column_id: str | None = None  # C### for column-level findings
    table_id: str | None = None  # T## for table-level findings (column_id null)
    issue_type: IssueType
    evidence: str
    proposed_treatment: str
    severity: Severity


class DismissedSignal(BaseModel):
    signal_id: str
    reason: str


class ProfilerOutput(BaseModel):
    column_roles: list[ColumnRoleAssignment]
    findings: list[Finding]
    dismissed_signals: list[DismissedSignal] = []


_EMPTY = (0, 0.0, False, None, "", [], {})
# Null/blank, padding and unparseable-date figures are already in the signals, so they are left out here.
_SUMMARY_KEYS = ("numeric_share", "datetime_share", "distinct_count", "sensitive")
MAX_RESULT_CHARS = 6_000


def _compact(value: Any) -> Any:
    """Drop empty or zero entries recursively to keep observations short."""
    if isinstance(value, dict):
        out = {k: _compact(v) for k, v in value.items()}
        return {k: v for k, v in out.items() if v not in _EMPTY or k in ("count", "value")}
    if isinstance(value, list):
        return [_compact(v) for v in value]
    return value


def table_ref(source_file: str, table: str) -> str:
    """Tool-facing table reference ``<source_file>/<table>``."""
    return f"{source_file}/{table}"


class ProfileTools:
    """Read-only tools over one run's profile (already aggregate or masked data)."""

    def __init__(self, profile: Mapping[str, Any], max_chars: int = MAX_RESULT_CHARS) -> None:
        self.profile = profile
        self.max_chars = max_chars
        self.inventory = Inventory(profile)
        self._tables: dict[str, tuple[Mapping[str, Any], str, Mapping[str, Any]]] = {
            table_ref(f["file_name"], name): (f, name, table)
            for f in profile["files"]
            for name, table in f["tables"].items()
        }

    def _cap(self, result: Any) -> Any:
        text = json.dumps(result, ensure_ascii=False, default=str)
        if len(text) <= self.max_chars:
            return result
        return {"truncated": True, "total_chars": len(text), "partial_json": text[: self.max_chars],
                "note": "result cut at the size cap; ask for a narrower view (a single column)"}

    def _table(self, table: str) -> tuple[Mapping[str, Any], str, Mapping[str, Any]]:
        if table in self.inventory.table_by_id:
            entry = self.inventory.table_by_id[table]
            table = entry.ref
        if table in self._tables:
            return self._tables[table]
        by_name = [ref for ref, (_, name, _) in self._tables.items() if name == table]
        if len(by_name) == 1:
            return self._tables[by_name[0]]
        raise ValueError(f"unknown table {table!r}; use one of {list(self._tables)}")

    def list_tables(self) -> list[dict[str, Any]]:
        return [
            {
                "table_id": self.inventory.table_id(f["file_name"], name), "table": ref, "source_file": f["file_name"], "table_name": name, "format": f["format"],
                "row_count": table["row_count"], "column_count": len(table["columns"]),
            }
            for ref, (f, name, table) in self._tables.items()
        ]

    def _column_name(self, column: str) -> str:
        entry = self.inventory.column_by_id.get(column)
        return entry.column if entry else column

    def get_table_profile(self, table: str) -> dict[str, Any]:
        f, name, data = self._table(table)
        columns = {
            column: _compact({k: stats.get(k) for k in _SUMMARY_KEYS}) for column, stats in data["columns"].items()
        }
        observations = {k: v for k, v in data["observations"].items() if k != "duplicate_checks"}
        structures = {}
        for where, obs in (f.get("observations") or {}).get("structures", {}).items():
            single = {k: v for k, v in obs.get("low_cardinality_fields", {}).items() if len(v) == 1}
            structures[where] = {"item_count": obs.get("item_count"), "single_valued_fields": single}
        return self._cap({
            "table": table_ref(f["file_name"], name),
            "row_count": data["row_count"],
            "columns": columns,
            "observations": _compact(observations),
            "nested_structures": _compact(structures),
        })

    def get_column_profile(self, table: str, column: str) -> dict[str, Any]:
        f, name, data = self._table(table)
        column = self._column_name(column)
        if column not in data["columns"]:
            raise ValueError(f"unknown column {column!r} in {table_ref(f['file_name'], name)}; "
                             f"columns are {list(data['columns'])}")
        return self._cap(
            {"table": table_ref(f["file_name"], name), "column": column, **_compact(data["columns"][column])}
        )

    def get_masked_sample(self, table: str, n: int = 3) -> list[dict[str, Any]]:
        _, _, data = self._table(table)
        return self._cap([
            {k: v for k, v in row.items() if k not in LINEAGE_COLUMNS}
            for row in data["sample_rows"][: max(1, min(n, MAX_SAMPLE_ROWS))]
        ])

    def get_relationships(self) -> list[dict[str, Any]]:
        out = []
        for rel in self.profile.get("relationships", []):
            entry = _compact(dict(rel))
            for side in ("from", "to"):
                entry[side] = {**rel[side], "table_ref": table_ref(rel[side]["source_file"], rel[side]["table"])}
            out.append(entry)
        return self._cap(out)

    def registry(self) -> ToolRegistry:
        table_arg = {"type": "string", "description": "Table id (T01..) or reference <source_file>/<table>."}
        return ToolRegistry([
            Tool("list_tables", "List every table with its source file, format, row and column counts.",
                 {"type": "object", "properties": {}}, self.list_tables),
            Tool("get_table_profile",
                 "Columns with summary statistics, duplicate-key checks, ranges and file-level observations "
                 "(key-set variants and low-cardinality fields of nested sources).",
                 {"type": "object", "properties": {"table": table_arg}, "required": ["table"]},
                 self.get_table_profile),
            Tool("get_column_profile",
                 "Full statistics of one column: date formats and unparseable examples, numeric range and "
                 "decimals, top values (counts only for sensitive columns).",
                 {"type": "object", "properties": {"table": table_arg, "column": {"type": "string", "description": "Column name or id (C001..)."}},
                  "required": ["table", "column"]},
                 self.get_column_profile),
            Tool("get_masked_sample", "Up to n masked sample rows of a table.",
                 {"type": "object",
                  "properties": {"table": table_arg,
                                 "n": {"type": "integer", "minimum": 1, "maximum": MAX_SAMPLE_ROWS}},
                  "required": ["table"]},
                 self.get_masked_sample),
            Tool("get_relationships",
                 "Cross-table value-overlap relationships: share of distinct values of a column found in a "
                 "near-unique column of another table, with missing counts and masked examples.",
                 {"type": "object", "properties": {}}, self.get_relationships),
        ])


def profile_columns(profile: Mapping[str, Any]) -> set[tuple[str, str, str]]:
    """Every (file, table, column) present in the profile."""
    return {
        (f["file_name"], t, c)
        for f in profile["files"]
        for t, table in f["tables"].items()
        for c in table["columns"]
    }


def _identifiers(profile: Mapping[str, Any]) -> set[str]:
    """File, table, column and JSON key names that must reach the model unmasked."""
    names: set[str] = set()

    def walk(node: Any) -> None:
        if isinstance(node, dict):
            for key, value in node.items():
                if key in ("file_name", "source_file", "table", "column") and isinstance(value, str):
                    names.add(value)
                if key in ("tables", "columns", "structures", "low_cardinality_fields") and isinstance(value, dict):
                    names.update(value)
                if key in ("keys", "key"):
                    names.update(v for v in (value if isinstance(value, list) else [value]) if isinstance(v, str))
                walk(value)
        elif isinstance(node, list):
            for item in node:
                walk(item)

    walk(profile)
    return names


class ProfilerAgent(Agent[ProfilerOutput]):
    definition = "profiler"
    output_model = ProfilerOutput

    def build_goal(self, context: Mapping[str, Any]) -> str:
        profile = context["profile"]
        inventory = Inventory(profile)
        return (
            "# Domain brief\n"
            f"{context['domain_brief'].strip()}\n\n"
            "# Column inventory (tables T##, columns C### with a type hint; refer to columns by id)\n"
            f"{inventory.prompt()}\n\n"
            "# Signals (deterministic; every one must be accounted for)\n"
            f"{signals_prompt(detect_signals(profile), inventory)}\n\n"
            "# Goal\nAssign a role to every column id and report evidenced data quality findings, "
            "using ids only."
        )

    def trusted_static(self, context: Mapping[str, Any]) -> Iterable[str]:
        return [context["domain_brief"].strip()]

    def tools(self, context: Mapping[str, Any]) -> ToolRegistry:
        return ProfileTools(context["profile"]).registry()

    def identifiers(self, context: Mapping[str, Any]) -> Iterable[str]:
        inventory = Inventory(context["profile"])
        return _identifiers(context["profile"]) | {t.ref for t in inventory.tables}

    def validate(self, output: ProfilerOutput, context: Mapping[str, Any]) -> None:
        inv = Inventory(context["profile"])
        problems: list[str] = []
        valid = f"valid column ids are {inv.id_range()}"
        seen: set[str] = set()
        for role in output.column_roles:
            if role.column_id not in inv.column_by_id:
                problems.append(f"column_roles: unknown column_id {role.column_id!r} ({valid})")
            elif role.column_id in seen:
                problems.append(f"column_roles: duplicate entry for {role.column_id}")
            seen.add(role.column_id)
        missing = [c for c in inv.columns if c.id not in seen]
        if missing:
            shown = ", ".join(f"{c.id} ({c.label})" for c in missing[:8])
            problems.append(f"column_roles: missing {len(missing)} column ids ({valid}); first missing: {shown}")
        roles = {r.column_id: r.inferred_role for r in output.column_roles}
        for finding in output.findings:
            if finding.column_id is None and finding.table_id is None:
                problems.append("findings: each finding needs a column_id or a table_id")
            if finding.column_id is not None and finding.column_id not in inv.column_by_id:
                problems.append(f"findings: unknown column_id {finding.column_id!r} ({valid})")
            if finding.table_id is not None and finding.table_id not in inv.table_by_id:
                valid_tables = f"{inv.tables[0].id}..{inv.tables[-1].id}"
                problems.append(f"findings: unknown table_id {finding.table_id!r} (valid table ids are {valid_tables})")
            if finding.issue_type is IssueType.SENSITIVE_DATA and finding.column_id in inv.column_by_id:
                if roles.get(finding.column_id) not in (InferredRole.PERSONAL_DATA, InferredRole.FREE_TEXT):
                    problems.append(
                        f"findings: sensitive_data on {finding.column_id} requires that column to have role "
                        "personal_data or free_text in column_roles"
                    )
        problems += self._signal_problems(output, context)
        if problems:
            raise ValueError("; ".join(problems[:MAX_PROBLEMS_REPORTED]))

    @staticmethod
    def _signal_problems(output: ProfilerOutput, context: Mapping[str, Any]) -> list[str]:
        known = {s.id for s in detect_signals(context["profile"])}
        problems: list[str] = []
        accounted: set[str] = set()
        for finding in output.findings:
            accounted.update(finding.signal_ids)
        for d in output.dismissed_signals:
            if len(d.reason.strip()) < MIN_DISMISSAL_REASON_CHARS:
                problems.append(f"dismissed_signals: reason for {d.signal_id} must be at least "
                                f"{MIN_DISMISSAL_REASON_CHARS} characters")
            accounted.add(d.signal_id)
            for quote in quotes_in(d.reason):
                if not is_verbatim(quote, context.get("domain_brief", "")):
                    problems.append(f"dismissed_signals: quote in reason for {d.signal_id} is not verbatim in the "
                                    f"domain brief: \"{quote[:80]}\"")
        unknown = sorted(accounted - known)
        if unknown:
            problems.append(f"unknown signal ids {unknown}; valid ids are {sorted(known)[0]}..{sorted(known)[-1]}")
        unaccounted = sorted(known - accounted)
        if unaccounted:
            problems.append(f"signals not accounted for (add each id to a finding's signal_ids or to "
                            f"dismissed_signals with a reason): {unaccounted}")
        return problems


def resolve_output(output: ProfilerOutput, profile: Mapping[str, Any]) -> dict[str, Any]:
    """Map ids back to file, table and column names; returns the document body for findings.json."""
    inv = Inventory(profile)

    def names(column_id: str | None, table_id: str | None) -> dict[str, Any]:
        if column_id is not None:
            c = inv.column_by_id[column_id]
            return {"source_file": c.source_file, "table": c.table, "column": c.column}
        t = inv.table_by_id[table_id]  # type: ignore[index]
        return {"source_file": t.source_file, "table": t.table, "column": None}

    return {
        "column_roles": [
            {**names(r.column_id, None), "inferred_role": r.inferred_role.value, "rationale": r.rationale}
            for r in output.column_roles
        ],
        "findings": [
            {"signal_ids": f.signal_ids, **names(f.column_id, f.table_id), "issue_type": f.issue_type.value,
             "evidence": f.evidence, "proposed_treatment": f.proposed_treatment, "severity": f.severity.value}
            for f in output.findings
        ],
        "dismissed_signals": [d.model_dump() for d in output.dismissed_signals],
    }


@dataclass(frozen=True)
class ProfilerAgentResult:
    run_id: str
    output: ProfilerOutput
    findings_path: Path
    tokens: int
    steps: int
    resolved: dict[str, Any]


def load_profile(settings: Settings, run_id: str) -> dict[str, Any]:
    path = settings.storage_root / "profile" / f"run_id={run_id}" / "profile.json"
    return json.loads(path.read_text(encoding="utf-8"))


def run_profiler_agent(
    llm: GuardedLLM, settings: Settings, run_id: str, on_step: Callable[[dict[str, Any]], None] | None = None
) -> ProfilerAgentResult:
    """Run the Profiler agent for ``run_id`` and save ``findings/run_id=<id>/findings.json``."""
    profile = load_profile(settings, run_id)
    pack = load_rule_pack(settings.project_root / "rulepacks" / profile["rule_pack"])
    try:
        run = ProfilerAgent(llm, on_step=on_step).run({"profile": profile, "domain_brief": pack.domain_brief})
    except AgentOutputError as exc:
        exc.debug_path = write_debug_transcript(settings.storage_root, run_id, ProfilerAgent.definition, exc)  # type: ignore[attr-defined]
        raise
    output = run.output
    resolved = resolve_output(output, profile)

    out_dir = settings.storage_root / "findings" / f"run_id={run_id}"
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / "findings.json"
    document = {
        "run_id": run_id,
        "rule_pack": profile["rule_pack"],
        "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "steps": run.steps,
        "tokens": run.tokens,
        **resolved,
    }
    path.write_text(json.dumps(document, indent=2, ensure_ascii=False), encoding="utf-8")
    llm.ops.log_agent_action(
        llm.dsn, run_id, ProfilerAgent.definition, "save_findings",
        {"path": str(path), "column_roles": len(output.column_roles), "findings": len(output.findings),
         "steps": run.steps, "tokens": run.tokens},
        "ok",
    )
    return ProfilerAgentResult(run_id, output, path, run.tokens, run.steps, resolved)
