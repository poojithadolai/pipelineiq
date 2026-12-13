"""Per-entity Silver plan: built by code from the approved spec, the rule pack and the profile (schema and statistics).

The plan is the only pack-specific input of the Silver agents. It contains no data values. Everything that follows
from the spec is resolved here, so generated code reads behaviour from the plan and never hard-codes it.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from typing import Any

import pyarrow as pa

from pipelineiq.codegen.contract import LINEAGE
from pipelineiq.codegen.silver_contract import (
    INPUT_SEQ,
    MASKED_PREFIX,
    SILVER_CONTRACT_VERSION,
)
from pipelineiq.rulepack import Action, FieldRole, FieldType, FlagCondition, RulePack, rule_fields
from pipelineiq.spec import ORDER_OF_OPERATIONS, TransformOp, stage_of

MASKED_ROLES = (FieldRole.PERSONAL_DATA, FieldRole.FREE_TEXT)
ARROW_TYPES: dict[FieldType, pa.DataType] = {
    FieldType.STRING: pa.string(), FieldType.INTEGER: pa.int64(), FieldType.NUMBER: pa.float64(),
    FieldType.BOOLEAN: pa.bool_(), FieldType.DATE: pa.date32(), FieldType.TIME: pa.string(),
    FieldType.TIMESTAMP: pa.timestamp("us", tz="UTC"),
}
QUARANTINE_COLUMNS = ("record_ref", "source_table", "reason_code", "rule_ids", "raw_values")


class PlanError(ValueError):
    """The approved spec cannot be turned into a Silver plan (it contradicts the rule pack or itself)."""


def silver_schema(plan: Mapping[str, Any]) -> pa.Schema:
    fields = [pa.field("record_ref", pa.string()), pa.field("source_table", pa.string())]
    fields += [pa.field(f["name"], ARROW_TYPES[FieldType(f["type"])]) for f in plan["fields"]]
    return pa.schema([*fields, pa.field("flags", pa.list_(pa.string()))])


def quarantine_schema() -> pa.Schema:
    return pa.schema([
        pa.field("record_ref", pa.string()), pa.field("source_table", pa.string()),
        pa.field("reason_code", pa.string()), pa.field("rule_ids", pa.list_(pa.string())),
        pa.field("raw_values", pa.string()),
    ])


def type_name(arrow_type: pa.DataType) -> str:
    """Arrow type as text, the same for in-memory and Parquet-read tables (a list item may be named item or element)."""
    if pa.types.is_list(arrow_type):
        return f"list<{type_name(arrow_type.value_type)}>"
    return str(arrow_type)


def _schema_listing(schema: pa.Schema) -> list[list[str]]:
    return [[f.name, type_name(f.type)] for f in schema]


def _merge_formats(existing: list[str], more: list[str]) -> list[str]:
    return [*existing, *(f for f in more if f not in existing)]


_CHRONO_FRACTION = re.compile(r"%\.[369]?f")


def strptime_formats(fmt: str) -> list[str]:
    """Python ``datetime.strptime`` equivalents of one chrono/polars format, in the order to try them.

    The profiler and the spec use the polars (chrono) dialect: ``%.f`` is an OPTIONAL "." plus fraction, ``%:z`` an
    offset with a colon. Python has neither, so the generated code must not translate formats itself (a wrong
    translation made every value of a column null). ``%.f`` gives two formats: without and with ``.%f``.
    """
    text = fmt.replace("%:z", "%z")
    if not _CHRONO_FRACTION.search(text):
        return [text]
    return list(dict.fromkeys([_CHRONO_FRACTION.sub("", text), _CHRONO_FRACTION.sub(".%f", text)]))


def _parse_entry(formats: list[str], default: str | None) -> dict[str, Any]:
    return {"formats": formats, "default_format": default,
            "strptime": [[py, fmt] for fmt in formats for py in strptime_formats(fmt)]}


def _default_format(profile: Mapping[str, Any], source_file: str, table: str, columns: list[str],
                    formats: list[str]) -> str | None:
    """The format most frequent in the profile over the field's columns; the first listed one on a tie or no data."""
    if not formats:
        return None
    counts = dict.fromkeys(formats, 0)
    f = next((f for f in profile["files"] if f["file_name"] == source_file), None)
    stats = ((f or {}).get("tables", {}).get(table, {}).get("columns", {}))
    for column in columns:
        for fmt, n in (stats.get(column, {}).get("datetime_formats") or {}).items():
            if fmt in counts:
                counts[fmt] += int(n)
    best = max(counts.values())
    return next(fmt for fmt in formats if counts[fmt] == best)


def _conversion_units(pack: RulePack) -> tuple[str, str] | None:
    """(from_unit, to_unit) of the first convention that declares both."""
    for convention in pack.conventions:
        p = convention.params
        if isinstance(p.get("from_unit"), str) and isinstance(p.get("to_unit"), str):
            return p["from_unit"], p["to_unit"]
    return None


def _source_plan(source: Mapping[str, Any], pack: RulePack, entity: str, profile: Mapping[str, Any],
                 order: int) -> dict[str, Any]:
    entity_def = pack.entities[entity]
    transformations = source["transformations"]
    mapped = {m["column"]: m["field"].split(".", 1)[1] for m in source["mappings"]}
    renames: dict[str, list[str]] = {}
    for t in transformations:
        if t["op"] == TransformOp.RENAME_VARIANT.value:
            canonical = t.get("canonical_column")
            if not canonical or not t.get("column"):
                raise PlanError(f"{source['table_id']}: a rename_variant has no resolved column names")
            renames.setdefault(canonical, []).append(t["column"])
    bronze_columns = [c for c in profile_columns(profile, source["source_file"], source["table"])]
    fields: list[dict[str, Any]] = []
    column_of_field: dict[str, list[str]] = {}
    for name, definition in entity_def.fields.items():
        column = next((c for c, f in mapped.items() if f == name), None)
        if column is None:
            fields.append({"field": name, "role": definition.role.value, "type": definition.type.value, "absent": True})
            continue
        read_from = [column, *dict.fromkeys(a for a in renames.get(column, []) if a != column)]
        own = [t for t in transformations if t["column"] in read_from]
        formats: list[str] = []
        shift = None
        unit: dict[str, Any] | None = None
        for t in sorted(own, key=lambda t: stage_of(TransformOp(t["op"]))):
            op = t["op"]
            if op == TransformOp.PARSE_DATETIME.value:
                formats = _merge_formats(formats, [t["format"]])
            elif op == TransformOp.SHIFT_INTERVAL.value and shift is None:
                shift = int(t["minutes"])
            elif op == TransformOp.UNIT_CONVERT.value and unit is None:
                units = _conversion_units(pack)
                if units is None or not t.get("unit_source_column"):
                    raise PlanError(
                        f"{source['table_id']}.{t['column']}: unit_convert needs a rule pack convention with "
                        "from_unit/to_unit params and a resolved unit column")
                unit = {"unit_column": t["unit_source_column"], "factor": t["factor"],
                        "from_unit": units[0], "to_unit": units[1], "reason_code": t.get("reason_code")}
        parse = None
        if definition.type in (FieldType.TIMESTAMP, FieldType.DATE):
            parse = _parse_entry(formats, _default_format(
                profile, source["source_file"], source["table"], read_from, formats))
        fields.append({
            "field": name, "role": definition.role.value, "type": definition.type.value, "read_from": read_from,
            "trim": any(t["op"] == TransformOp.TRIM.value for t in own), "parse": parse, "shift_minutes": shift,
            "unit_convert": unit,
        })
        column_of_field[name] = read_from
    flags = _flags(source, pack, mapped, column_of_field, entity)
    return {
        "order": order, "table_id": source["table_id"], "source_file": source["source_file"], "table": source["table"],
        "fields": fields, "absent_fields": [f["field"] for f in fields if f.get("absent")], "flags": flags,
        "input_columns": [*bronze_columns, INPUT_SEQ, *(fl["input_column"] for fl in flags if fl.get("input_column"))],
    }


def profile_columns(profile: Mapping[str, Any], source_file: str, table: str) -> list[str]:
    f = next((f for f in profile["files"] if f["file_name"] == source_file), None)
    if f is None or table not in f["tables"]:
        raise PlanError(f"the profile has no table {source_file}/{table} that the spec names")
    return [*LINEAGE, *f["tables"][table]["columns"]]


def _flags(source: Mapping[str, Any], pack: RulePack, mapped: Mapping[str, str],
           column_of_field: Mapping[str, list[str]], entity: str) -> list[dict[str, Any]]:
    """FLAG reason codes that apply to this source, with the physical columns each one depends on."""
    columns: dict[str, list[str]] = {}
    for t in source["transformations"]:
        code = t.get("reason_code")
        if t["op"] == TransformOp.UNIT_CONVERT.value and not code:  # the pack's code for "a conversion was applied"
            code = next((rc.code for rc in pack.reason_codes if rc.flag_condition is FlagCondition.CONVERSION_APPLIED), None)
        if t["op"] in (TransformOp.FLAG.value, TransformOp.UNIT_CONVERT.value) and code:
            columns.setdefault(code, [])
            if t["column"] not in columns[code]:
                columns[code].append(t["column"])
    role_of = {col: pack.entities[entity].fields[f].role for col, f in mapped.items()}
    for field, cols in column_of_field.items():  # alternates inherit the role of their canonical column
        for col in cols:
            role_of.setdefault(col, pack.entities[entity].fields[field].role)
    out: list[dict[str, Any]] = []
    for code, cols in columns.items():
        rc = pack.reason_code(code)
        if rc is None or rc.action is not Action.FLAG:
            raise PlanError(f"{source['table_id']}: flag {code!r} is not a FLAG reason code of the rule pack")
        entry: dict[str, Any] = {"reason_code": code, "condition": rc.flag_condition.value, "columns": cols}
        if rc.flag_condition is FlagCondition.MASKING_CHANGED_VALUE:
            eligible = [c for c in cols if role_of.get(c) in rc.flag_roles]
            if not eligible:
                continue  # none of its columns has a role the pack flags: the flag never applies here
            entry.update(columns=eligible, input_column=f"{MASKED_PREFIX}{code}")
        out.append(entry)
    return out


def _rule_plan(rule: Any) -> dict[str, Any]:
    return rule.model_dump(mode="json", exclude_none=True)


def build_entity_plan(spec: Mapping[str, Any], pack: RulePack, profile: Mapping[str, Any], entity: str) -> dict[str, Any]:
    sources = [s for s in spec["sources"] if s.get("entity") == entity]
    bound = {b["rule_id"] for b in spec["rule_bindings"]}
    rules = [r for r in pack.rules if r.entity == entity and r.id in bound]
    refs: dict[str, list[str]] = {}
    for r in rules:
        if getattr(r, "ref_entity", None):
            for ref in rule_fields(r):
                e, _, f = ref.partition(".")
                if e == r.ref_entity and f not in refs.setdefault(e, []):
                    refs[e].append(f)
    plan = {
        "contract_version": SILVER_CONTRACT_VERSION,
        "entity": entity,
        "description": pack.entities[entity].description,
        "order_of_operations": ORDER_OF_OPERATIONS,
        "fields": [{"name": n, "role": f.role.value, "type": f.type.value, "interval": f.interval,
                    "description": f.description} for n, f in pack.entities[entity].fields.items()],
        "sources": [_source_plan(s, pack, entity, profile, i) for i, s in enumerate(sources)],
        "rules": [_rule_plan(r) for r in rules],
        "refs": refs,
        "reason_codes": [rc.model_dump(mode="json", exclude_none=True) for rc in pack.reason_codes],
        "precedence": pack.precedence(),
        "conventions": [c.model_dump(mode="json") for c in pack.conventions],
    }
    plan["output"] = {"silver": _schema_listing(silver_schema(plan)), "quarantine": _schema_listing(quarantine_schema())}
    return plan


def build_silver_plans(spec: Mapping[str, Any], pack: RulePack, profile: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    """Plans of every entity that has at least one source, in dependency order (referenced entities first)."""
    entities = [e for e in pack.entities if any(s.get("entity") == e for s in spec["sources"])]
    plans = {e: build_entity_plan(spec, pack, profile, e) for e in entities}
    for e, plan in plans.items():
        for ref in plan["refs"]:
            if ref not in plans:
                raise PlanError(f"entity {e} has a rule that references {ref}, which no source of the spec feeds")
    return {e: plans[e] for e in dependency_order(plans)}


def dependency_order(plans: Mapping[str, Mapping[str, Any]]) -> list[str]:
    """Topological order by rule references; ties keep the pack's entity order. A cycle is a plan error."""
    done: list[str] = []
    remaining = list(plans)
    while remaining:
        ready = [e for e in remaining if all(r in done or r == e for r in plans[e]["refs"])]
        if not ready:
            raise PlanError(f"rules reference each other in a cycle: {remaining}")
        done.append(ready[0])
        remaining.remove(ready[0])
    return done


def plan_fingerprint(plan: Mapping[str, Any]) -> str:
    """Hash of everything that shapes the code, never data and never file or table names."""
    body = json.loads(json.dumps(plan))
    for s in body["sources"]:
        s.pop("source_file", None)
        s.pop("table", None)
        for f in s["fields"]:
            if f.get("parse"):
                f["parse"].pop("strptime", None)  # derived from formats by code: same meaning, keeps stored code reusable
    text = json.dumps({"contract": SILVER_CONTRACT_VERSION, "plan": body}, sort_keys=True, ensure_ascii=False)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:16]


def plan_words(plan: Mapping[str, Any]) -> set[str]:
    """Every identifier-like word of a plan (schema names, formats are text but harmless): kept intact in prompts."""
    import re

    return set(re.findall(r"[A-Za-z_][A-Za-z0-9_\.\[\]]*", json.dumps(plan)))
