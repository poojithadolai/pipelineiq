"""Hand-written stand-ins for what generated Silver code and tests look like (used by the fake-LLM loop tests).

The code is driven by the plan only (no column or entity names), as the contract requires; it implements the rule types
the telecom fixture pack uses (not_null, range, reference) and no flags.
"""

GOOD_CODE = '''
import json
from datetime import timedelta

import polars as pl
import pyarrow as pa

TYPES = {"string": pa.string(), "integer": pa.int64(), "number": pa.float64(), "boolean": pa.bool_(),
         "date": pa.date32(), "time": pa.string(), "timestamp": pa.timestamp("us", tz="UTC")}
HIDDEN = ("record_ref", "source_file", "locator", "load_ts", "run_id", "_seq")


def _blank(v):
    return v is None or not v.strip()


def _timestamps(values, formats, shift):
    s = pl.Series("v", [None if _blank(v) else v.strip() for v in values], dtype=pl.String)
    result = pl.Series("t", [None] * len(values), dtype=pl.Datetime("us", "UTC"))
    for fmt in formats:
        result = result.fill_null(s.str.to_datetime(format=fmt, strict=False, time_zone="UTC", time_unit="us"))
    if not formats:
        result = s.str.to_datetime(strict=False, time_zone="UTC", time_unit="us")
    if shift:
        result = result + timedelta(minutes=shift)
    return result.to_list()


def _field(table, f, n):
    if f.get("absent"):
        return [None] * n
    values = [None] * n
    for column in f["read_from"]:
        got = table.column(column).to_pylist() if column in table.column_names else [None] * n
        values = [v if v is not None and not _blank(v) else g for v, g in zip(values, got)]
    kind = f["type"]
    if kind in ("timestamp", "date"):
        parse = f.get("parse") or {}
        stamps = _timestamps(values, parse.get("formats", []), f.get("shift_minutes"))
        return [s.date() if (s is not None and kind == "date") else s for s in stamps]
    if kind in ("number", "integer"):
        out = []
        for v in values:
            try:
                out.append(None if _blank(v) else (float(v.strip()) if kind == "number" else int(v.strip())))
            except ValueError:
                out.append(None)
        return out
    return [None if _blank(v) else (v.strip() if f.get("trim") else v) for v in values]


def _fires(rule, row, ref_values):
    kind, value = rule["type"], row.get(rule.get("field"))
    if kind == "not_null":
        return value is None
    if kind == "range":
        return value is not None and ((rule.get("min") is not None and value < rule["min"])
                                      or (rule.get("max") is not None and value > rule["max"]))
    if kind == "allowed_values":
        return value is not None and value not in rule["values"]
    if kind == "reference":
        return value is None or value not in ref_values[(rule["ref_entity"], rule["ref_field"])]
    raise NotImplementedError(kind)


def transform_silver(inputs: dict, refs: dict, plan: dict, ctx: dict) -> dict:
    ref_values = {(e, f): set(refs[e].column(f).to_pylist()) for e, fields in plan["refs"].items() for f in fields}
    rank = {code: i for i, code in enumerate(plan["precedence"])}
    silver, quarantine = [], []
    for source in plan["sources"]:
        table = inputs[source["table_id"]]
        n = table.num_rows
        canon = {f["field"]: _field(table, f, n) for f in source["fields"]}
        raw_columns = [c for c in table.column_names if c not in HIDDEN and not c.startswith("_masked__")]
        raw = {c: table.column(c).to_pylist() for c in raw_columns}
        refs_col = table.column("record_ref").to_pylist()
        seqs = table.column("_seq").to_pylist()
        for i in range(n):
            row = {name: values[i] for name, values in canon.items()}
            fired = [r for r in plan["rules"] if _fires(r, row, ref_values)]
            if fired:
                code = min((r["reason_code"] for r in fired), key=lambda c: rank.get(c, len(rank)))
                quarantine.append((seqs[i], {
                    "record_ref": refs_col[i], "source_table": source["table_id"], "reason_code": code,
                    "rule_ids": [r["id"] for r in fired],
                    "raw_values": json.dumps({c: raw[c][i] for c in raw_columns}, ensure_ascii=False)}))
            else:
                silver.append((seqs[i], {"record_ref": refs_col[i], "source_table": source["table_id"], **row,
                                         "flags": []}))
    silver.sort(key=lambda x: x[0])
    quarantine.sort(key=lambda x: x[0])
    s_schema = pa.schema([("record_ref", pa.string()), ("source_table", pa.string()),
                          *[(f["name"], TYPES[f["type"]]) for f in plan["fields"]], ("flags", pa.list_(pa.string()))])
    q_schema = pa.schema([("record_ref", pa.string()), ("source_table", pa.string()), ("reason_code", pa.string()),
                          ("rule_ids", pa.list_(pa.string())), ("raw_values", pa.string())])
    return {"silver": pa.Table.from_pylist([r for _, r in silver], schema=s_schema),
            "quarantine": pa.Table.from_pylist([r for _, r in quarantine], schema=q_schema)}
'''

DROPS_A_RECORD = GOOD_CODE.replace("    silver.sort(key=lambda x: x[0])", "    silver = silver[1:]\n    silver.sort(key=lambda x: x[0])")
WRONG_PRECEDENCE = GOOD_CODE.replace("min((r[\"reason_code\"] for r in fired)", "max((r[\"reason_code\"] for r in fired)")
ADDS_A_FLAG = GOOD_CODE.replace('"flags": []', '"flags": ["PII_MASKED"]')
WRONG_TYPE = GOOD_CODE.replace('"number": pa.float64()', '"number": pa.float32()')
USES_OPEN = GOOD_CODE.replace("def _blank(v):", "def _blank(v):\n    open('x')")
CRASHES = GOOD_CODE.replace("rank = {code", "rank = {}[0]\n    rank = {code")

GOOD_TESTS = '''
import json
import re

import pyarrow as pa
import pytest


def _refs(tables):
    return [r for t in tables for r in t.column("record_ref").to_pylist()]


def test_conservation_every_input_record_is_in_exactly_one_output(inputs, silver, quarantine):
    expected = sorted(_refs(inputs.values()))
    assert sorted(_refs([silver, quarantine])) == expected
    assert silver.num_rows + quarantine.num_rows == sum(t.num_rows for t in inputs.values())


def test_quarantine_rows_use_the_pack_vocabulary(plan, quarantine):
    codes = {rc["code"] for rc in plan["reason_codes"] if rc["action"] == "QUARANTINE"}
    order = [r["id"] for r in plan["rules"]]
    rule_reason = {r["id"]: r["reason_code"] for r in plan["rules"]}
    for row in quarantine.to_pylist():
        assert row["reason_code"] in codes
        assert row["rule_ids"] and len(set(row["rule_ids"])) == len(row["rule_ids"])
        assert row["rule_ids"] == sorted(row["rule_ids"], key=order.index)
        best = min((rule_reason[r] for r in row["rule_ids"]), key=plan["precedence"].index)
        assert row["reason_code"] == best
        assert isinstance(json.loads(row["raw_values"]), dict)


def _named(table):
    return [(f.name, re.sub(r"list<(?:item|element): ", "list<", str(f.type))) for f in table.schema]


def test_columns_and_types_follow_the_plan(plan, silver, quarantine):
    assert _named(silver) == [tuple(x) for x in plan["output"]["silver"]]
    assert _named(quarantine) == [tuple(x) for x in plan["output"]["quarantine"]]
    assert silver.column("record_ref").null_count == 0


def test_silver_rows_violate_no_rule(plan, silver, refs):
    for rule in plan["rules"]:
        if rule["type"] == "not_null":
            assert silver.column(rule["field"]).null_count == 0
        elif rule["type"] == "range":
            values = [v for v in silver.column(rule["field"]).to_pylist() if v is not None]
            assert all(rule.get("min") is None or v >= rule["min"] for v in values)
            assert all(rule.get("max") is None or v <= rule["max"] for v in values)
        elif rule["type"] == "reference":
            known = set(refs[rule["ref_entity"]].column(rule["ref_field"]).to_pylist())
            assert all(v in known for v in silver.column(rule["field"]).to_pylist())


def test_quarantined_rows_really_violate_a_rule(plan, inputs, quarantine):
    raw = {}
    for table in inputs.values():
        for row in table.to_pylist():
            raw[row["record_ref"]] = row
    checked = 0
    for row in quarantine.to_pylist():
        if "duration_present" in row["rule_ids"]:
            assert (raw[row["record_ref"]]["duration_sec"] or "").strip() == ""
            checked += 1
    assert checked >= 1 or not any("duration_present" in r["rule_ids"] for r in quarantine.to_pylist())


def test_the_transform_is_deterministic(silver, quarantine, silver_rerun, quarantine_rerun):
    assert silver.equals(silver_rerun) and quarantine.equals(quarantine_rerun)
'''

WEAK_TESTS = '''
def test_only_checks_shapes(plan, inputs, silver, quarantine, silver_rerun):
    assert silver.num_rows >= 0 and quarantine.num_rows >= 0 and plan["entity"] and inputs
    assert silver_rerun.num_rows >= 0
'''

WRONG_TESTS = "def test_wrong(plan, inputs, silver, quarantine, silver_rerun):\n    assert silver.num_rows == 999\n"
