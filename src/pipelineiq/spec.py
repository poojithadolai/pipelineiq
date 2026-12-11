"""Pipeline specification: the Planner's contract for the code agents.

The Planner answers with ids only (``PlannerOutput``). Code scores every decision deterministically
(``confidence.py``) and builds the ``PipelineSpec``; names are resolved from ids when the spec is saved.
Transformations use a fixed, domain-neutral vocabulary.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, model_validator

from pipelineiq.profile_inventory import Inventory
from pipelineiq.rulepack import DecisionKind, EvidenceKind, Tier


class TransformOp(StrEnum):
    TRIM = "trim"
    CAST_NUMBER = "cast_number"
    PARSE_DATETIME = "parse_datetime"
    SHIFT_INTERVAL = "shift_interval"
    UNIT_CONVERT = "unit_convert"
    RENAME_VARIANT = "rename_variant"
    FLAG = "flag"


# Operations that embody a judgement call must point at the decision that justifies them.
OP_DECISION_KINDS: dict[TransformOp, set[DecisionKind]] = {
    TransformOp.PARSE_DATETIME: {DecisionKind.DATE_FORMAT, DecisionKind.TIMESTAMP_SEMANTICS},
    TransformOp.SHIFT_INTERVAL: {DecisionKind.TIMESTAMP_SEMANTICS},
    TransformOp.UNIT_CONVERT: {DecisionKind.UNIT_HANDLING},
    TransformOp.RENAME_VARIANT: {DecisionKind.SCHEMA_DRIFT_MAPPING},
}


class _Model(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Transformation(_Model):
    op: TransformOp
    column_id: str
    decision_id: str | None = None
    format: str | None = None  # parse_datetime: a format the profile detected for the column
    minutes: int | None = None  # shift_interval: signed shift in minutes
    factor: float | None = None  # unit_convert: multiply by factor
    unit_source: str | None = None  # unit_convert: column id that declares the source unit
    canonical_column_id: str | None = None  # rename_variant: the column the drifted one is merged into
    reason_code: str | None = None  # flag: reason code from the rule pack

    @model_validator(mode="after")
    def _params(self) -> Transformation:
        needs = {
            TransformOp.PARSE_DATETIME: ("format",),
            TransformOp.SHIFT_INTERVAL: ("minutes", "decision_id"),
            TransformOp.UNIT_CONVERT: ("factor", "decision_id"),
            TransformOp.RENAME_VARIANT: ("canonical_column_id", "decision_id"),
            TransformOp.FLAG: ("reason_code",),
        }.get(self.op, ())
        missing = [n for n in needs if getattr(self, n) in (None, "")]
        if missing:
            raise ValueError(f"transformation {self.op.value} on {self.column_id} needs {missing}")
        if self.op is TransformOp.UNIT_CONVERT and self.factor is not None and self.factor <= 0:
            raise ValueError("unit_convert factor must be positive")
        return self


class ColumnMapping(_Model):
    column_id: str
    field: str  # logical "entity.field"


class SourceSpec(_Model):
    table_id: str
    entity: str | None = None  # logical entity this table feeds; null for a table the pipeline does not use
    mappings: list[ColumnMapping] = Field(default_factory=list)
    absent_fields: list[str] = Field(default_factory=list)  # logical "entity.field" this source does not carry
    transformations: list[Transformation] = Field(default_factory=list)


class RuleBinding(_Model):
    rule_id: str
    columns: dict[str, list[str]]  # logical "entity.field" -> physical column ids (one per source)
    parameters: dict[str, Any] = Field(default_factory=dict)


class DecisionDraft(_Model):
    id: str
    kind: DecisionKind
    summary: str
    chosen: str
    alternatives: list[str] = Field(default_factory=list)
    evidence_kind: EvidenceKind
    # C###, S###, T## ids, "a verbatim quote", or value:<C###|T##>=<text found in the profile>
    evidence_refs: list[str] = Field(default_factory=list)


class PlannerOutput(_Model):
    sources: list[SourceSpec]
    rule_bindings: list[RuleBinding] = Field(default_factory=list)
    decisions: list[DecisionDraft] = Field(default_factory=list)


class DecisionStatus(StrEnum):
    AUTO_ACCEPTED = "auto_accepted"
    PENDING_APPROVAL = "pending_approval"
    APPROVED = "approved"
    CHANGED = "changed"


class Decision(DecisionDraft):
    """A planner decision plus everything code computed about it. The LLM never sets these fields."""

    tier: Tier
    coverage: float | None = None
    approval_required: bool
    reasons: list[str] = Field(default_factory=list)
    status: DecisionStatus
    final_choice: str | None = None


class PipelineSpec(_Model):
    run_id: str
    rule_pack: str
    targets: list[str]
    sources: list[SourceSpec]
    rule_bindings: list[RuleBinding]
    decisions: list[Decision]

    def pending_decisions(self) -> list[Decision]:
        return [d for d in self.decisions if d.approval_required]


def content_hash(document: Mapping[str, Any]) -> str:
    """sha256 of the canonical JSON of ``document``."""
    text = json.dumps(document, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def resolve_spec(spec: PipelineSpec, inventory: Inventory) -> dict[str, Any]:
    """Spec as a JSON document with file, table and column names added next to every id."""

    def col(column_id: str | None) -> dict[str, Any]:
        entry = inventory.column_by_id.get(column_id or "")
        return {"column": entry.column} if entry else {}

    doc = spec.model_dump(mode="json")
    for source in doc["sources"]:
        table = inventory.table_by_id[source["table_id"]]
        source.update(source_file=table.source_file, table=table.table)
        for item in (*source["mappings"], *source["transformations"]):
            item.update(col(item["column_id"]))
        for t in source["transformations"]:
            if t.get("unit_source"):
                t["unit_source_column"] = col(t["unit_source"]).get("column")
            if t.get("canonical_column_id"):
                t["canonical_column"] = col(t["canonical_column_id"]).get("column")
    for binding in doc["rule_bindings"]:
        binding["column_names"] = {
            field: [inventory.column_by_id[c].label for c in ids if c in inventory.column_by_id]
            for field, ids in binding["columns"].items()
        }
    return doc
