"""Rule pack format: domain-neutral models and loader for ``rulepacks/<pack>/rule_pack.yaml``.

A pack declares logical entities and fields (with roles), conventions, reason codes, rules and the
declarative Gold layer. Rules refer to LOGICAL fields only; the Planner maps them to physical columns later.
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
    # A timestamp that labels an interval (its start or end) rather than an instant. Approval policy for
    # interval_only_kinds decisions applies to these fields only.
    interval: bool = False
    optional: bool = False  # a source may lack it; code then marks the field absent without agent action


class LogicalEntity(_Model):
    description: str = ""
    fields: dict[str, LogicalField] = Field(min_length=1)


class Convention(_Model):
    id: str
    description: str
    params: dict[str, Any] = Field(default_factory=dict)


class FlagCondition(StrEnum):
    """When a FLAG reason code is attached to a record. One definition, enforced by the Silver tests."""

    SOURCE_NAME_MAPPED = "source_name_mapped"
    CONVERSION_APPLIED = "conversion_applied"
    NON_DEFAULT_DATE_FORMAT = "non_default_date_format"
    MASKING_CHANGED_VALUE = "masking_changed_value"


FLAG_SEMANTICS: dict[FlagCondition, str] = {
    FlagCondition.SOURCE_NAME_MAPPED: "the record's source field names were mapped from an alternate (drifted) name: "
                                      "the value was read from the alternate column of a rename_variant (the preferred column's "
                                      "value is null and the alternate's is not). Bronze tables hold the union of the "
                                      "columns of all records of a source, so the preferred column is usually PRESENT "
                                      "in the table with a null value: the flag depends only on which column the "
                                      "record's value came from, never on whether the preferred column exists",
    FlagCondition.CONVERSION_APPLIED: "a unit conversion was actually applied to this record's value (the record's unit "
                                      "differed from the target unit); never merely because a conversion is allowed",
    FlagCondition.NON_DEFAULT_DATE_FORMAT: "a text date was parsed with a format other than the column's default "
                                           "(most frequent) format for this record",
    FlagCondition.MASKING_CHANGED_VALUE: "deterministic masking CHANGED a value of this record (masked value differs from "
                                         "the raw value) in a column whose role is listed in flag_roles; not merely because "
                                         "the column is sensitive",
}


class ReasonCode(_Model):
    code: str
    action: Action
    description: str
    flag_condition: FlagCondition | None = None  # required for FLAG codes
    flag_roles: list[FieldRole] = Field(default_factory=list)  # masking_changed_value: roles the flag is raised for

    @model_validator(mode="after")
    def _flag_fields(self) -> ReasonCode:
        if self.action is Action.FLAG and self.flag_condition is None:
            raise ValueError(f"FLAG reason code {self.code} needs a flag_condition")
        if self.action is Action.QUARANTINE and (self.flag_condition or self.flag_roles):
            raise ValueError(f"QUARANTINE reason code {self.code} must not declare flag_condition or flag_roles")
        if self.flag_roles and self.flag_condition is not FlagCondition.MASKING_CHANGED_VALUE:
            raise ValueError(f"{self.code}: flag_roles only applies to masking_changed_value")
        return self


class _Rule(_Model):
    id: str
    entity: str
    reason_code: str
    description: str = ""


class NotNullRule(_Rule):
    type: Literal["not_null"]
    field: str


class ValidTimestampRule(_Rule):
    """A date or timestamp that is missing, unparseable or later than the moment the record was loaded is invalid."""

    type: Literal["valid_timestamp"]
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
    NotNullRule | ValidTimestampRule | RangeRule | AllowedValuesRule | DuplicateRule | ReferenceRule | ValidityWindowRule
    | MonotonicRule,
    Field(discriminator="type"),
]


GAP_QUARANTINED = "QUARANTINED"
GAP_EXPLAINED_BY_EVENT = "EXPLAINED_BY_EVENT"
GAP_UNEXPLAINED = "UNEXPLAINED"
GAP_REASON_CLASSES = (GAP_QUARANTINED, GAP_EXPLAINED_BY_EVENT, GAP_UNEXPLAINED)


class GoldKind(StrEnum):
    """What a Gold output computes; the semantics of each kind are platform text (codegen/gold_contract.py)."""

    DAILY_MEASURE = "daily_measure"
    DAILY_CHARGE = "daily_charge"
    GAP_REPORT = "gap_report"


class GoldCalendar(_Model):
    timezone: str = Field(min_length=1)  # IANA name; the calendar day of a timestamp is taken in this zone
    interval_minutes: int = Field(gt=0, le=1440)  # expected grid step

    @model_validator(mode="after")
    def _known_zone(self) -> GoldCalendar:
        from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

        try:
            ZoneInfo(self.timezone)
        except (ZoneInfoNotFoundError, ValueError) as exc:
            raise ValueError(f"unknown timezone {self.timezone!r}") from exc
        if 1440 % self.interval_minutes:
            raise ValueError("interval_minutes must divide a day")
        return self


class GoldMeasure(_Model):
    """The silver entity whose rows are aggregated: one row = one value of ``key`` at ``timestamp``."""

    entity: str
    key: str
    timestamp: str
    value: str


class GoldPopulation(_Model):
    """Who is expected on the grid, and when: one window [start, end) per row; null start or end is open."""

    entity: str
    key: str
    start: str | None = None
    end: str | None = None


class GoldLookup(_Model):
    """One step of a reference chain: rows of ``entity`` whose ``match`` fields equal the fields found so far."""

    entity: str
    match: dict[str, str] = Field(min_length=1)  # lookup entity field -> field available so far
    start: str | None = None  # validity window of the row at the slot time: start inclusive, end exclusive
    end: str | None = None


class GoldWindowRate(_Model):
    """A rate that replaces the base rate when the slot's local time of day lies in [start, end) (may wrap midnight)."""

    rate: str
    start: str
    end: str


class GoldPricing(_Model):
    lookups: list[GoldLookup] = Field(min_length=1)
    rate: str  # price per unit of the measure
    window_rate: GoldWindowRate | None = None
    daily_fixed: str | None = None  # fixed amount per calendar day, spread evenly over that day's grid slots
    label: str  # field naming what priced a slot (shown per output row with its amount)


class GoldEvents(_Model):
    """Events that open and close windows explaining missing slots of a key."""

    entity: str
    key: str
    timestamp: str
    type: str
    opens: list[str] = Field(min_length=1)
    closes: list[str] = Field(default_factory=list)


class GoldGapReasons(_Model):
    precedence: list[str]
    events: GoldEvents | None = None

    @model_validator(mode="after")
    def _vocabulary(self) -> GoldGapReasons:
        if sorted(self.precedence) != sorted(GAP_REASON_CLASSES) or self.precedence[-1] != GAP_UNEXPLAINED:
            raise ValueError(f"gap_reasons.precedence must order {list(GAP_REASON_CLASSES)} with {GAP_UNEXPLAINED} last")
        return self


# Output column roles per kind, with their default names; a pack may rename a role in ``outputs[].columns``.
GOLD_COLUMN_ROLES: dict[GoldKind, dict[str, str]] = {
    GoldKind.DAILY_MEASURE: {"value": "value"},
    GoldKind.DAILY_CHARGE: {"energy": "energy_charge", "fixed": "fixed_charge", "total": "total_charge",
                            "labels": "labels", "label_amounts": "label_amounts"},
    GoldKind.GAP_REPORT: {},
}


class GoldOutput(_Model):
    name: str = Field(pattern=r"^[a-z][a-z0-9_]*$")
    kind: GoldKind
    description: str = ""
    columns: dict[str, str] = Field(default_factory=dict)  # output role -> column name

    @model_validator(mode="after")
    def _roles(self) -> GoldOutput:
        unknown = sorted(set(self.columns) - set(GOLD_COLUMN_ROLES[self.kind]))
        if unknown:
            raise ValueError(f"unknown column roles {unknown} for kind {self.kind.value}; "
                             f"known: {sorted(GOLD_COLUMN_ROLES[self.kind])}")
        return self

    def column(self, role: str) -> str:
        return self.columns.get(role, GOLD_COLUMN_ROLES[self.kind][role])


class GoldDefinition(_Model):
    """Declarative Gold layer: daily aggregates over SILVER rows only (quarantined records never count)."""

    calendar: GoldCalendar
    period: Literal["observed_days"] = "observed_days"
    measure: GoldMeasure
    population: GoldPopulation
    pricing: GoldPricing | None = None
    gap_reasons: GoldGapReasons | None = None
    outputs: list[GoldOutput] = Field(min_length=1)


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
    # Decision kinds whose approval policy applies only to fields marked ``interval: true`` in the pack; the same
    # decisions on other (point-in-time) fields are auto-accepted and logged.
    interval_only_kinds: list[DecisionKind] = Field(default_factory=list)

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
    gold: GoldDefinition | None = None
    approval_policy: ApprovalPolicy = Field(default_factory=ApprovalPolicy)
    # Quarantine reason codes, highest precedence first. A record failing several rules gets the first code listed that
    # fired as its primary reason. Codes not listed follow in definition order.
    quarantine_precedence: list[str] = Field(default_factory=list)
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

    def _gold_problems(self, check: Any) -> list[str]:
        return _gold_problems_impl(self, check)

    def precedence(self) -> list[str]:
        """Every QUARANTINE reason code, highest precedence first."""
        quarantine = [rc.code for rc in self.reason_codes if rc.action is Action.QUARANTINE]
        return [*self.quarantine_precedence, *(c for c in quarantine if c not in self.quarantine_precedence)]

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
        for code in self.quarantine_precedence:
            rc = self.reason_code(code)
            if rc is None or rc.action is not Action.QUARANTINE:
                errors.append(f"quarantine_precedence: {code!r} is not a QUARANTINE reason code")
        if len(set(self.quarantine_precedence)) != len(self.quarantine_precedence):
            errors.append("quarantine_precedence lists a code twice")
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
                if rule.type == "valid_timestamp" and kind is not None and kind not in _TEMPORAL:
                    errors.append(f"{where}: valid_timestamp field must be date or timestamp")

        if self.gold is not None:
            errors += self._gold_problems(check)
        if errors:
            raise ValueError("; ".join(errors))
        return self


def _gold_problems_impl(pack: RulePack, check: Any) -> list[str]:
    gold = pack.gold
    assert gold is not None
    errors: list[str] = []
    m, p = gold.measure, gold.population
    where = "gold.measure"
    check(m.entity, m.key, where)
    if check(m.entity, m.timestamp, where) not in (None, FieldType.TIMESTAMP):
        errors.append(f"{where}: timestamp must be a timestamp field")
    if check(m.entity, m.value, where) not in (None, *_NUMERIC):
        errors.append(f"{where}: value must be numeric")
    where = "gold.population"
    check(p.entity, p.key, where)
    for f in (p.start, p.end):
        if f is not None and check(p.entity, f, where) not in (None, *_TEMPORAL):
            errors.append(f"{where}: {f} must be a date or timestamp")
    kinds = [o.kind for o in gold.outputs]
    names = [o.name for o in gold.outputs]
    if len(set(names)) != len(names):
        errors.append("gold.outputs: duplicate output names")
    if GoldKind.DAILY_CHARGE in kinds and gold.pricing is None:
        errors.append("gold: a daily_charge output needs a pricing section")
    if GoldKind.GAP_REPORT in kinds and gold.gap_reasons is None:
        errors.append("gold: a gap_report output needs a gap_reasons section")
    if gold.pricing is not None:
        available = {f: m.entity for f in (pack.entities[m.entity].fields if m.entity in pack.entities else {})}
        for i, step in enumerate(gold.pricing.lookups):
            where = f"gold.pricing.lookups[{i}]"
            for theirs, ours in step.match.items():
                check(step.entity, theirs, where)
                if ours not in available:
                    errors.append(f"{where}: {ours!r} is not a field of the measure or of an earlier lookup")
            for f in (step.start, step.end):
                if f is not None and check(step.entity, f, where) not in (None, *_TEMPORAL):
                    errors.append(f"{where}: {f} must be a date or timestamp")
            if step.entity in pack.entities:
                available |= {f: step.entity for f in pack.entities[step.entity].fields}
        pricing = gold.pricing
        numeric = [pricing.rate] + ([pricing.window_rate.rate] if pricing.window_rate else []) + \
            ([pricing.daily_fixed] if pricing.daily_fixed else [])
        for f in numeric + [pricing.label] + ([pricing.window_rate.start, pricing.window_rate.end]
                                               if pricing.window_rate else []):
            if f not in available:
                errors.append(f"gold.pricing: {f!r} is not a field of a lookup entity")
            elif f in numeric and pack.field_type(available[f], f) not in _NUMERIC:
                errors.append(f"gold.pricing: {f} must be numeric")
    events = gold.gap_reasons.events if gold.gap_reasons else None
    if events is not None:
        where = "gold.gap_reasons.events"
        check(events.entity, events.key, where)
        check(events.entity, events.type, where)
        if check(events.entity, events.timestamp, where) not in (None, *_TEMPORAL):
            errors.append(f"{where}: timestamp must be a date or timestamp")
        if set(events.opens) & set(events.closes):
            errors.append(f"{where}: an event type cannot both open and close a window")
    return errors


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
