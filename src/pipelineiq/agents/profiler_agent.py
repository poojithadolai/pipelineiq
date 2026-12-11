"""Profiler agent: reads the deterministic profile and a domain brief, returns column roles and findings.

Nothing about a particular dataset is hardcoded here: file, table and column names come from the
profile, domain knowledge comes from the rule pack's ``domain_brief.md``. Deterministic checks
reject roles or findings that name something the profile does not contain.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import Any

from pydantic import BaseModel

from pipelineiq.agents.base import Agent
from pipelineiq.guarded_llm import GuardedLLM
from pipelineiq.readers import LINEAGE_COLUMNS
from pipelineiq.rulepack import FieldRole, load_rule_pack
from pipelineiq.settings import Settings

SAMPLE_ROWS_IN_PROMPT = 3
MAX_PROBLEMS_REPORTED = 15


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


class ColumnRoleAssignment(BaseModel):
    source_file: str
    table: str
    column: str
    inferred_role: InferredRole
    rationale: str


class Finding(BaseModel):
    source_file: str
    table: str
    column: str | None = None
    issue_type: IssueType
    evidence: str
    proposed_treatment: str
    severity: Severity


class ProfilerOutput(BaseModel):
    column_roles: list[ColumnRoleAssignment]
    findings: list[Finding]


INSTRUCTIONS = f"""You are a data profiling analyst in a data engineering pipeline.
You receive a deterministic profile of every table in a dataset (statistics, observations, masked sample rows,
cross-table relationships) and a short domain brief. Personal data is masked or shown as counts only.

Tasks:
1. Give EVERY column of EVERY table in the profile exactly one inferred_role from: {', '.join(r.value for r in InferredRole)}.
   entity_id identifies a record or entity; reference_key points to another entity; event_timestamp is a point in time;
   measurement is a numeric quantity; unit declares a measurement unit; status is a small set of states or codes;
   free_text is unstructured text; personal_data identifies a person; other fits none of these.
2. Report data quality findings that the profile evidences. issue_type must be one of:
   {', '.join(i.value for i in IssueType)}. severity is low, medium or high.
   Cite concrete numbers from the profile in evidence, and propose a treatment (clean, flag, quarantine, map,
   convert, or ask a human) in proposed_treatment. Use the domain brief to judge what is an error and what is normal.
   Check every issue_type against the evidence before you finish. In particular compare: declared units or timestamp
   bases across batches or sources (mixed_units, timestamp_semantics: is a timestamp the start or the end of its
   interval, per the domain brief or the source's own declaration), key-set variants (schema_drift), unparseable
   date-shaped values (invalid_dates), duplicate_checks (duplicate_keys, conflicting_duplicates), and relationships
   with missing_in_b_count above zero (orphan_references).
Rules: use only source_file, table and column names that appear in the profile; never invent names. Use column=null
for table-level findings. Do not guess hidden values of masked or sensitive columns."""

_EMPTY = (0, 0.0, False, None, "", [], {})


def _compact(value: Any) -> Any:
    """Drop empty or zero entries recursively to keep the prompt short."""
    if isinstance(value, dict):
        out = {k: _compact(v) for k, v in value.items()}
        return {k: v for k, v in out.items() if v not in _EMPTY or k in ("count", "value")}
    if isinstance(value, list):
        return [_compact(v) for v in value]
    return value


def compact_profile(profile: Mapping[str, Any]) -> dict[str, Any]:
    """Prompt-sized view of the profile: schema, statistics, observations and masked samples."""
    files = []
    for f in profile["files"]:
        tables = {}
        for name, table in f["tables"].items():
            samples = [
                {k: v for k, v in row.items() if k not in LINEAGE_COLUMNS}
                for row in table["sample_rows"][:SAMPLE_ROWS_IN_PROMPT]
            ]
            tables[name] = _compact(
                {
                    "row_count": table["row_count"],
                    "columns": table["columns"],
                    "observations": table["observations"],
                    "sample_rows": samples,
                }
            )
        files.append(
            {"file_name": f["file_name"], "format": f["format"], "tables": tables,
             "observations": _compact(f["observations"])}
        )
    return {"files": files, "relationships": _compact(profile.get("relationships", []))}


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
    name = "profiler"
    instructions = INSTRUCTIONS
    output_model = ProfilerOutput

    def build_prompt(self, context: Mapping[str, Any]) -> str:
        return (
            "# Domain brief\n"
            f"{context['domain_brief'].strip()}\n\n"
            "# Profile (JSON)\n"
            f"{json.dumps(compact_profile(context['profile']), ensure_ascii=False)}"
        )

    def identifiers(self, context: Mapping[str, Any]) -> Iterable[str]:
        return _identifiers(context["profile"])

    def validate(self, output: ProfilerOutput, context: Mapping[str, Any]) -> None:
        known = profile_columns(context["profile"])
        tables = {(f, t) for f, t, _ in known}
        problems: list[str] = []
        seen: set[tuple[str, str, str]] = set()
        for role in output.column_roles:
            key = (role.source_file, role.table, role.column)
            if key not in known:
                problems.append(f"column_roles: {key} is not in the profile")
            elif key in seen:
                problems.append(f"column_roles: duplicate entry for {key}")
            seen.add(key)
        missing = sorted(known - seen)
        if missing:
            problems.append(
                f"column_roles: missing roles for {len(missing)} columns, e.g. {missing[:MAX_PROBLEMS_REPORTED]}"
            )
        for finding in output.findings:
            where = (finding.source_file, finding.table)
            if where not in tables:
                problems.append(f"findings: unknown source_file/table {where}")
            elif finding.column is not None and (*where, finding.column) not in known:
                problems.append(f"findings: unknown column {(*where, finding.column)}")
        if problems:
            raise ValueError("; ".join(problems[:MAX_PROBLEMS_REPORTED]))


@dataclass(frozen=True)
class ProfilerAgentResult:
    run_id: str
    output: ProfilerOutput
    findings_path: Path
    tokens: int


def load_profile(settings: Settings, run_id: str) -> dict[str, Any]:
    path = settings.storage_root / "profile" / f"run_id={run_id}" / "profile.json"
    return json.loads(path.read_text(encoding="utf-8"))


def run_profiler_agent(llm: GuardedLLM, settings: Settings, run_id: str) -> ProfilerAgentResult:
    """Run the Profiler agent for ``run_id`` and save ``findings/run_id=<id>/findings.json``."""
    profile = load_profile(settings, run_id)
    pack = load_rule_pack(settings.project_root / "rulepacks" / profile["rule_pack"])
    output = ProfilerAgent(llm).run({"profile": profile, "domain_brief": pack.domain_brief})

    out_dir = settings.storage_root / "findings" / f"run_id={run_id}"
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / "findings.json"
    tokens = llm.tokens_by_agent[ProfilerAgent.name]
    document = {
        "run_id": run_id,
        "rule_pack": profile["rule_pack"],
        "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "tokens": tokens,
        **output.model_dump(mode="json"),
    }
    path.write_text(json.dumps(document, indent=2, ensure_ascii=False), encoding="utf-8")
    llm.ops.log_agent_action(
        llm.dsn, run_id, ProfilerAgent.name, "save_findings",
        {"path": str(path), "column_roles": len(output.column_roles), "findings": len(output.findings)}, "ok",
    )
    return ProfilerAgentResult(run_id, output, path, tokens)
