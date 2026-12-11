"""Rule pack format: domain-neutral models and loader for ``rulepacks/<pack>/rule_pack.yaml``.

A pack declares logical entities and fields (with roles), conventions, reason codes, rules and
aggregates. Rules refer to LOGICAL fields only; the Planner maps them to physical columns later.
The loader rejects unknown rule types, unknown reason codes and unknown entity or field references.
"""

from __future__ import annotations

from enum import StrEnum
from pathlib import Path
from typing import Annotated, Any, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

RULE_PACK_FILE = "rule_pack.yaml"
DOMAIN_BRIEF_FILE = "domain_brief.md"


class RulePackError(ValueError):
    """Raised when a rule pack is missing, malformed or internally inconsistent."""


class FieldRole(StrEnum):
    ENTITY_ID = "entity_id"
    EVENT_TIMESTAMP = "event_timestamp"
    MEASUREMENT = "measurement"
    UNIT = "unit"
    STATUS = "status"
    FREE_TEXT = "free_text"
    PERSONAL_DATA = "personal_data"
    REFERENCE_KEY = "reference_key"


class FieldType(StrEnum):
    STRING = "string"
    INTEGER = "integer"
    NUMBER = "number"
    BOOLEAN = "boolean"
    DATE = "date"
    TIME = "time"
    TIMESTAMP = "timestamp"


class Action(StrEnum):
    QUARANTINE = "QUARANTINE"
    FLAG = "FLAG"


class Tier(StrEnum):
    HIGH = "HIGH"
    MEDIUM = "MEDIUM"
    LOW = "LOW"


class EvidenceKind(StrEnum):
    DECLARED_IN_DATA = "declared_in_data"
    STATED_IN_DOMAIN_BRIEF = "stated_in_domain_brief"
    INFERRED = "inferred"


class DecisionKind(StrEnum):
    FIELD_MAPPING = "field_mapping"
    TIMESTAMP_SEMANTICS = "timestamp_semantics"
    UNIT_HANDLING = "unit_handling"
    DATE_FORMAT = "date_format"
    SCHEMA_DRIFT_MAPPING = "schema_drift_mapping"
    DUPLICATE_POLICY = "duplicate_policy"
    RULE_BINDING = "rule_binding"
    REFERENCE_BINDING = "reference_binding"


_NUMERIC = {FieldType.INTEGER, FieldType.NUMBER}
_TEMPORAL = {FieldType.DATE, FieldType.TIMESTAMP}


class _Model(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Metadata(_Model):
    name: str
    version: str
    domain: str
    description: str = ""


class LogicalField(_Model):
    role: FieldRole
    type: FieldType = FieldType.STRING
    description: str = ""
    optional: bool = False  # a source may lack it; code then marks the field absent without agent action


class LogicalEntity(_Model):
    description: str = ""
    fields: dict[str, LogicalField] = Field(min_length=1)


class Convention(_Model):
    id: str
    description: str
    params: dict[str, Any] = Field(default_factory=dict)


class ReasonCode(_Model):
    code: str
    action: Action
    description: str


class _Rule(_Model):
    id: str
    entity: str
    reason_code: str
    description: str = ""


class NotNullRule(_Rule):
    type: Literal["not_null"]
    field: str


class RangeRule(_Rule):
    """Values outside the inclusive [min, max] bounds are rejected; either bound may be omitted."""

    type: Literal["range"]
    field: str
    min: float | None = None
    max: float | None = None

    @model_validator(mode="after")
    def _has_bound(self) -> RangeRule:
        if self.min is None and self.max is None:
            raise ValueError("range rule needs min and/or max")
        return self


class AllowedValuesRule(_Rule):
    type: Literal["allowed_values"]
    field: str
    values: list[str] = Field(min_length=1)


class DuplicatePolicy(StrEnum):
    KEEP_FIRST = "keep_first"
    QUARANTINE_ALL_ON_CONFLICT = "quarantine_all_on_conflict"


class DuplicateRule(_Rule):
    type: Literal["duplicate"]
    key: list[str] = Field(min_length=1)
    policy: DuplicatePolicy


class ReferenceRule(_Rule):
    """``entity.field`` must exist in ``ref_entity.ref_field``."""

    type: Literal["reference"]
    field: str
    ref_entity: str
    ref_field: str


class ValidityWindowRule(_Rule):
    """``entity.field`` must lie inside the start/end of the matching ``ref_entity`` row."""

    type: Literal["validity_window"]
    field: str
    join_field: str
    ref_entity: str
    ref_join_field: str
    ref_start_field: str
    ref_end_field: str


class MonotonicRule(_Rule):
    type: Literal["monotonic_non_decreasing"]
    field: str
    partition_by: list[str] = Field(min_length=1)
    order_by: str


Rule = Annotated[
    NotNullRule | RangeRule | AllowedValuesRule | DuplicateRule | ReferenceRule | ValidityWindowRule | MonotonicRule,
    Field(discriminator="type"),
]


class Measure(_Model):
    name: str
    function: Literal["sum", "count", "count_distinct", "min", "max", "avg", "derived"]
    field: str | None = None  # "entity.field"
    description: str = ""


class TimeBucket(_Model):
    field: str  # "entity.field"
    unit: Literal["hour", "day", "week", "month"]


class BusinessRule(_Model):
    id: str
    description: str


class AggregateDefinition(_Model):
    id: str
    description: str = ""
    source_entity: str
    group_by: list[str] = Field(default_factory=list)  # "entity.field"
    time_bucket: TimeBucket | None = None
    measures: list[Measure] = Field(min_length=1)
    parameters: dict[str, Any] = Field(default_factory=dict)
    business_rules: list[BusinessRule] = Field(default_factory=list)


class ApprovalPolicy(_Model):
    """Deterministic confidence thresholds and when a human must approve a planning decision."""

    evidence_tiers: dict[EvidenceKind, Tier] = Field(default_factory=lambda: {
        EvidenceKind.DECLARED_IN_DATA: Tier.HIGH,
        EvidenceKind.STATED_IN_DOMAIN_BRIEF: Tier.MEDIUM,
        EvidenceKind.INFERRED: Tier.LOW,
    })
    min_coverage_high: float = Field(default=0.98, ge=0, le=1)
    min_coverage_medium: float = Field(default=0.9, ge=0, le=1)
    max_competing_high: int = Field(default=0, ge=0)
    max_competing_medium: int = Field(default=2, ge=0)
    undeclared_max_tier: Tier = Tier.MEDIUM
    approval_tiers: list[Tier] = Field(default_factory=lambda: [Tier.LOW])
    always_require_when_not_declared: list[DecisionKind] = Field(default_factory=list)

    @model_validator(mode="after")
    def _ordered(self) -> ApprovalPolicy:
        if self.min_coverage_medium > self.min_coverage_high:
            raise ValueError("min_coverage_medium must not exceed min_coverage_high")
        if self.max_competing_medium < self.max_competing_high:
            raise ValueError("max_competing_medium must not be below max_competing_high")
        missing = [k.value for k in EvidenceKind if k not in self.evidence_tiers]
        if missing:
            raise ValueError(f"evidence_tiers missing {missing}")
        return self


def rule_fields(rule: Any) -> list[str]:
    """Every logical ``entity.field`` a rule refers to, own entity first."""
    own = [rule.field] if hasattr(rule, "field") else []
    if rule.type == "duplicate":
        own = list(rule.key)
    elif rule.type == "validity_window":
        own = [rule.field, rule.join_field]
    elif rule.type == "monotonic_non_decreasing":
        own = [rule.field, *rule.partition_by, rule.order_by]
    refs: list[str] = []
    if rule.type == "reference":
        refs = [rule.ref_field]
    elif rule.type == "validity_window":
        refs = [rule.ref_join_field, rule.ref_start_field, rule.ref_end_field]
    out = [f"{rule.entity}.{f}" for f in dict.fromkeys(own)]
    out += [f"{rule.ref_entity}.{f}" for f in dict.fromkeys(refs)]
    return out


class RulePack(_Model):
    metadata: Metadata
    entities: dict[str, LogicalEntity] = Field(min_length=1)
    conventions: list[Convention] = Field(default_factory=list)
    reason_codes: list[ReasonCode] = Field(min_length=1)
    rules: list[Rule] = Field(default_factory=list)
    aggregates: list[AggregateDefinition] = Field(default_factory=list)
    approval_policy: ApprovalPolicy = Field(default_factory=ApprovalPolicy)
    default_unit: str | None = None  # measurement unit assumed for sources without a unit column
    domain_brief: str = ""
    source_text: str = Field(default="", exclude=True)

    @property
    def interval_minutes(self) -> int | None:
        """The pack's time grain: ``params.interval_minutes`` of the first convention declaring it."""
        for convention in self.conventions:
            value = convention.params.get("interval_minutes")
            if isinstance(value, int) and value > 0:
                return value
        return None

    def rule(self, rule_id: str) -> Any | None:
        return next((r for r in self.rules if r.id == rule_id), None)

    def reason_code(self, code: str) -> ReasonCode | None:
        return next((rc for rc in self.reason_codes if rc.code == code), None)

    def field_type(self, entity: str, field: str) -> FieldType:
        return self.entities[entity].fields[field].type

    @model_validator(mode="after")
    def _check_references(self) -> RulePack:
        errors: list[str] = []
        codes = [rc.code for rc in self.reason_codes]
        if len(set(codes)) != len(codes):
            errors.append("duplicate reason code definitions")
        rule_ids = [r.id for r in self.rules]
        if len(set(rule_ids)) != len(rule_ids):
            errors.append("duplicate rule ids")

        def check(entity: str, field: str | None, where: str) -> FieldType | None:
            if entity not in self.entities:
                errors.append(f"{where}: unknown entity {entity!r}")
                return None
            if field is None:
                return None
            if field not in self.entities[entity].fields:
                errors.append(f"{where}: unknown field {entity}.{field}")
                return None
            return self.field_type(entity, field)

        def check_ref(ref: str, where: str) -> None:
            entity, _, field = ref.partition(".")
            check(entity, field or None, where)

        for rule in self.rules:
            where = f"rule {rule.id}"
            if rule.reason_code not in codes:
                errors.append(f"{where}: unknown reason code {rule.reason_code!r}")
            if rule.type == "duplicate":
                for key in rule.key:
                    check(rule.entity, key, where)
            elif rule.type == "reference":
                check(rule.entity, rule.field, where)
                check(rule.ref_entity, rule.ref_field, where)
            elif rule.type == "validity_window":
                kinds = [
                    check(rule.entity, rule.field, where),
                    check(rule.ref_entity, rule.ref_start_field, where),
                    check(rule.ref_entity, rule.ref_end_field, where),
                ]
                check(rule.entity, rule.join_field, where)
                check(rule.ref_entity, rule.ref_join_field, where)
                if any(k is not None and k not in _TEMPORAL for k in kinds):
                    errors.append(f"{where}: validity_window fields must be date or timestamp")
            elif rule.type == "monotonic_non_decreasing":
                kind = check(rule.entity, rule.field, where)
                check(rule.entity, rule.order_by, where)
                for key in rule.partition_by:
                    check(rule.entity, key, where)
                if kind is not None and kind not in _NUMERIC:
                    errors.append(f"{where}: monotonic field must be numeric")
            else:
                kind = check(rule.entity, rule.field, where)
                if rule.type == "range" and kind is not None and kind not in _NUMERIC:
                    errors.append(f"{where}: range field must be numeric")

        for agg in self.aggregates:
            where = f"aggregate {agg.id}"
            check(agg.source_entity, None, where)
            refs = list(agg.group_by) + [m.field for m in agg.measures if m.field]
            refs += [agg.time_bucket.field] if agg.time_bucket else []
            for ref in refs:
                check_ref(ref, where)
        if errors:
            raise ValueError("; ".join(errors))
        return self


def load_rule_pack(pack_dir: str | Path) -> RulePack:
    """Load and validate ``<pack_dir>/rule_pack.yaml`` (plus ``domain_brief.md`` when present)."""
    pack_dir = Path(pack_dir)
    path = pack_dir / RULE_PACK_FILE
    if not path.is_file():
        raise RulePackError(f"{RULE_PACK_FILE} not found in {pack_dir}")
    try:
        raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    except yaml.YAMLError as exc:
        raise RulePackError(f"{path}: invalid YAML: {exc}") from exc
    if not isinstance(raw, dict):
        raise RulePackError(f"{path}: expected a mapping at top level")
    raw["source_text"] = path.read_text(encoding="utf-8")
    brief = pack_dir / DOMAIN_BRIEF_FILE
    if brief.is_file():
        raw["domain_brief"] = brief.read_text(encoding="utf-8")
    try:
        return RulePack.model_validate(raw)
    except ValidationError as exc:
        problems = "; ".join(f"{'.'.join(map(str, e['loc']))}: {e['msg']}" for e in exc.errors())
        raise RulePackError(f"{path}: {problems}") from exc
