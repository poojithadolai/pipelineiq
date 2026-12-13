"""Per-output Gold plans: built by code from the rule pack's ``gold`` section (no data values, no spec decisions).

A plan names the inputs (validated silver entities and, for a gap report, the placed quarantine keys) with their Arrow
column types, the definitions the kind needs and the exact output columns. Generated code reads behaviour from it.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from typing import Any

import pyarrow as pa

from pipelineiq.codegen.gold_contract import (
    COMPLETE,
    DAY_COLUMN,
    EXPECTED,
    GOLD_CONTRACT_VERSION,
    PRESENT,
    PRICED,
    QUARANTINE_INPUT_SUFFIX,
    REASON_COLUMN,
)
from pipelineiq.codegen.silver_plan import ARROW_TYPES, type_name
from pipelineiq.rulepack import GOLD_COLUMN_ROLES, GoldKind, GoldOutput, RulePack


class GoldPlanError(ValueError):
    """The rule pack has no usable Gold definition."""


def silver_entity_schema(pack: RulePack, entity: str) -> pa.Schema:
    """The columns of a validated silver table of ``entity`` (as the Silver contract writes them)."""
    fields = [pa.field("record_ref", pa.string()), pa.field("source_table", pa.string())]
    fields += [pa.field(n, ARROW_TYPES[f.type]) for n, f in pack.entities[entity].fields.items()]
    return pa.schema([*fields, pa.field("flags", pa.list_(pa.string()))])


def quarantine_keys_schema(pack: RulePack) -> pa.Schema:
    m = pack.gold.measure  # type: ignore[union-attr]
    return pa.schema([pa.field("record_ref", pa.string()), pa.field("source_table", pa.string()),
                      pa.field("reason_code", pa.string()),
                      pa.field(m.key, ARROW_TYPES[pack.field_type(m.entity, m.key)]),
                      pa.field(m.timestamp, pa.timestamp("us", tz="UTC"))])


def output_schema(pack: RulePack, output: GoldOutput) -> pa.Schema:
    gold = pack.gold
    assert gold is not None
    m = gold.measure
    key = pa.field(m.key, ARROW_TYPES[pack.field_type(m.entity, m.key)])
    day = pa.field(DAY_COLUMN, pa.date32())
    counts = [pa.field(PRESENT, pa.int64()), pa.field(EXPECTED, pa.int64()), pa.field(COMPLETE, pa.bool_())]
    if output.kind is GoldKind.DAILY_MEASURE:
        return pa.schema([key, day, pa.field(output.column("value"), pa.float64()), *counts])
    if output.kind is GoldKind.DAILY_CHARGE:
        assert gold.pricing is not None
        money = [output.column("energy")] + ([output.column("fixed")] if gold.pricing.daily_fixed else []) + \
            [output.column("total")]
        return pa.schema([key, day, *(pa.field(c, pa.float64()) for c in money),
                          pa.field(PRESENT, pa.int64()), pa.field(PRICED, pa.int64()), pa.field(EXPECTED, pa.int64()),
                          pa.field(COMPLETE, pa.bool_()), pa.field(output.column("labels"), pa.list_(pa.string())),
                          pa.field(output.column("label_amounts"), pa.list_(pa.float64()))])
    return pa.schema([key, pa.field(m.timestamp, pa.timestamp("us", tz="UTC")), day,
                      pa.field(REASON_COLUMN, pa.string())])


def schema_listing(schema: pa.Schema) -> list[list[str]]:
    return [[f.name, type_name(f.type)] for f in schema]


def schema_from_listing(listing: list[list[str]]) -> pa.Schema:
    """Inverse of ``schema_listing`` for the types a Gold plan uses."""
    simple = {"string": pa.string(), "double": pa.float64(), "int64": pa.int64(), "bool": pa.bool_(),
              "date32[day]": pa.date32(), "timestamp[us, tz=UTC]": pa.timestamp("us", tz="UTC"),
              "list<string>": pa.list_(pa.string()), "list<double>": pa.list_(pa.float64())}
    return pa.schema([pa.field(name, simple[kind]) for name, kind in listing])


def input_entities(pack: RulePack, output: GoldOutput) -> dict[str, str]:
    """Input name -> role, in a fixed order: the measure, the population, then what the kind needs."""
    gold = pack.gold
    assert gold is not None
    names: dict[str, str] = {gold.measure.entity: "measure"}
    names.setdefault(gold.population.entity, "population")
    if output.kind is GoldKind.DAILY_CHARGE and gold.pricing is not None:
        for step in gold.pricing.lookups:
            names.setdefault(step.entity, "lookup")
    if output.kind is GoldKind.GAP_REPORT and gold.gap_reasons is not None:
        names[gold.measure.entity + QUARANTINE_INPUT_SUFFIX] = "quarantine_keys"
        if gold.gap_reasons.events is not None:
            names.setdefault(gold.gap_reasons.events.entity, "events")
    return names


def build_gold_plan(pack: RulePack, output: GoldOutput) -> dict[str, Any]:
    gold = pack.gold
    assert gold is not None
    inputs = {}
    for name, role in input_entities(pack, output).items():
        schema = quarantine_keys_schema(pack) if role == "quarantine_keys" else silver_entity_schema(pack, name)
        entity = name.removesuffix(QUARANTINE_INPUT_SUFFIX)
        inputs[name] = {"entity": entity, "role": role, "description": pack.entities[entity].description,
                        "columns": schema_listing(schema)}
    plan: dict[str, Any] = {
        "contract_version": GOLD_CONTRACT_VERSION,
        "name": output.name,
        "kind": output.kind.value,
        "description": output.description,
        "calendar": gold.calendar.model_dump(mode="json"),
        "period": gold.period,
        "measure": gold.measure.model_dump(mode="json"),
        "population": gold.population.model_dump(mode="json", exclude_none=True),
        "inputs": inputs,
        "columns": {role: output.column(role) for role in GOLD_COLUMN_ROLES[output.kind]},
        "output": schema_listing(output_schema(pack, output)),
    }
    if output.kind is GoldKind.DAILY_CHARGE:
        plan["pricing"] = gold.pricing.model_dump(mode="json", exclude_none=True)  # type: ignore[union-attr]
    if output.kind is GoldKind.GAP_REPORT:
        plan["gap_reasons"] = gold.gap_reasons.model_dump(mode="json", exclude_none=True)  # type: ignore[union-attr]
        plan["quarantine_precedence"] = pack.precedence()
    return plan


def build_gold_plans(pack: RulePack) -> dict[str, dict[str, Any]]:
    if pack.gold is None:
        raise GoldPlanError(f"rule pack {pack.metadata.name} declares no gold section")
    return {o.name: build_gold_plan(pack, o) for o in pack.gold.outputs}


def gold_fingerprint(plan: Mapping[str, Any]) -> str:
    """Hash of everything that shapes the code (contract version and plan), never data."""
    text = json.dumps({"contract": GOLD_CONTRACT_VERSION, "kind": "gold", "plan": plan}, sort_keys=True,
                      ensure_ascii=False)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:16]


def plan_words(plan: Mapping[str, Any]) -> set[str]:
    """Identifier-like words of a plan: kept intact in prompts (they are pack names, not data)."""
    import re

    return set(re.findall(r"[A-Za-z_][A-Za-z0-9_]*", json.dumps(plan)))
