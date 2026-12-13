"""Pipeline specification: the Planner's contract for the code agents.

The Planner answers with ids only (``PlannerOutput``). Code scores every decision deterministically
(``confidence.py``) and builds the ``PipelineSpec``; names are resolved from ids when the spec is saved.
Transformations use a fixed, domain-neutral vocabulary.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable, Mapping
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


# Operations that embody a judgement call are linked by code to the decision that justifies them: the first
# decision of a matching kind whose evidence cites the transformation's column (see ``linked_decision``).
OP_DECISION_KINDS: dict[TransformOp, set[DecisionKind]] = {
    TransformOp.PARSE_DATETIME: {DecisionKind.DATE_FORMAT},
    TransformOp.SHIFT_INTERVAL: {DecisionKind.TIMESTAMP_SEMANTICS},
    TransformOp.UNIT_CONVERT: {DecisionKind.UNIT_HANDLING},
    TransformOp.RENAME_VARIANT: {DecisionKind.SCHEMA_DRIFT_MAPPING},
}


# Order in which generated Silver code applies transformations to a record; rule evaluation comes last, on canonical
# values (range rules see converted values).
STAGE_ORDER: tuple[tuple[str, tuple[TransformOp, ...]], ...] = (
    ("rename / schema map", (TransformOp.RENAME_VARIANT,)),
    ("trim and cast", (TransformOp.TRIM, TransformOp.CAST_NUMBER)),
    ("unit conversion", (TransformOp.UNIT_CONVERT,)),
    ("timestamp parse and shift", (TransformOp.PARSE_DATETIME, TransformOp.SHIFT_INTERVAL)),
    ("flag", (TransformOp.FLAG,)),
)
ORDER_OF_OPERATIONS = (
    "1 rename/schema map -> 2 trim/cast -> 3 unit conversion -> 4 timestamp parse/shift -> 5 rule evaluation "
    "(on canonical, converted values)"
)


def stage_of(op: TransformOp) -> int:
    return next(i for i, (_, ops) in enumerate(STAGE_ORDER) if op in ops)


class _Model(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Transformation(BaseModel):
    model_config = ConfigDict(extra="ignore")  # a stray decision_id from the model is dropped, not an error

    op: TransformOp
    column_id: str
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
            TransformOp.SHIFT_INTERVAL: ("minutes",),
            TransformOp.UNIT_CONVERT: ("factor",),
            TransformOp.RENAME_VARIANT: ("canonical_column_id",),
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
    # Filled by code: every field of the entity that no column supplies. The model may list one to override.
    absent_fields: list[str] = Field(default_factory=list)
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


def cites(draft: DecisionDraft, column_id: str | None, with_value: bool = False) -> bool:
    """True when the decision's evidence names ``column_id`` (``C###``, or ``value:C###=...`` when required)."""
    if not column_id:
        return False
    refs = [r.strip() for r in draft.evidence_refs]
    return any(r.startswith(f"value:{column_id}=") for r in refs) or (not with_value and column_id in refs)


def link_targets(t: Transformation) -> list[str]:
    """Column ids whose citation links a decision to the transformation, best match first."""
    extra = {TransformOp.UNIT_CONVERT: t.unit_source, TransformOp.RENAME_VARIANT: t.canonical_column_id}.get(t.op)
    return [t.column_id, *([extra] if extra else [])]


def linked_decision(decisions: Iterable[DecisionDraft], t: Transformation) -> DecisionDraft | None:
    """Deterministic link (column id, operation -> decision kind); no decision ids are exchanged with the model."""
    kinds = OP_DECISION_KINDS.get(t.op)
    if not kinds:
        return None
    decisions = list(decisions)
    for target in link_targets(t):
        for d in decisions:
            if d.kind in kinds and cites(d, target):
                return d
    return None


class PlannerOutput(_Model):
    sources: list[SourceSpec]
    rule_bindings: list[RuleBinding] = Field(default_factory=list)
    decisions: list[DecisionDraft] = Field(default_factory=list)


class DecisionStatus(StrEnum):
    AUTO_ACCEPTED = "auto_accepted"
    PENDING_APPROVAL = "pending_approval"
    APPROVED = "approved"
    CHANGED = "changed"
    INHERITED = "inherited"  # carried over unchanged from the previous approved spec (drift mode)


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
    for source, source_doc in zip(spec.sources, doc["sources"], strict=True):
        for t, t_doc in zip(source.transformations, source_doc["transformations"], strict=True):
            link = linked_decision(spec.decisions, t)
            t_doc["decision_id"] = link.id if link else None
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


def plan_from_document(doc: Mapping[str, Any]) -> PlannerOutput:
    """Rebuild the planner's answer from a saved spec document (resolved names and computed fields are ignored)."""

    def keep(model: type[BaseModel], data: Mapping[str, Any]) -> dict[str, Any]:
        return {k: v for k, v in data.items() if k in model.model_fields}

    sources = [
        {**keep(SourceSpec, s),
         "mappings": [keep(ColumnMapping, m) for m in s["mappings"]],
         "transformations": [keep(Transformation, t) for t in s["transformations"]]}
        for s in doc["sources"]
    ]
    return PlannerOutput.model_validate({
        "sources": sources,
        "rule_bindings": [keep(RuleBinding, b) for b in doc["rule_bindings"]],
        "decisions": [keep(DecisionDraft, d) for d in doc["decisions"]],
    })
