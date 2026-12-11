"""Deterministic Silver gates: platform checks on the transform output that no agent can grade itself on.

They run on every candidate (alongside the generated tests) and again, on the written files, in the reconciliation.
"""

from __future__ import annotations

import json
import shutil
from collections import Counter
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from pipelineiq.codegen.silver_plan import quarantine_schema, silver_schema, type_name

MAX_LISTED = 5


class ConservationError(RuntimeError):
    """Bronze records are lost, duplicated or invented between Bronze and Silver + quarantine."""


def _listed(items: Sequence[Any]) -> str:
    shown = ", ".join(str(i) for i in items[:MAX_LISTED])
    return shown + (f", ... ({len(items)} in total)" if len(items) > MAX_LISTED else "")


def input_refs(inputs: Mapping[str, pa.Table]) -> dict[str, str]:
    """record_ref -> table_id over all inputs (a record_ref in two tables is reported by the conservation check)."""
    return {ref: table_id for table_id, table in inputs.items() for ref in table.column("record_ref").to_pylist()}


def conservation_problems(inputs: Mapping[str, pa.Table], silver: pa.Table, quarantine: pa.Table) -> list[str]:
    """Every input record is in silver or quarantine exactly once; nothing else is."""
    problems: list[str] = []
    expected = Counter(ref for table in inputs.values() for ref in table.column("record_ref").to_pylist())
    in_silver = Counter(silver.column("record_ref").to_pylist())
    in_quarantine = Counter(quarantine.column("record_ref").to_pylist())
    seen = in_silver + in_quarantine
    repeated = sorted(r for r, n in seen.items() if n > 1)
    if repeated:
        problems.append(f"{len(repeated)} records appear more than once in the output (silver and quarantine together): "
                        f"{_listed(repeated)}")
    lost = sorted(r for r in expected if r not in seen)
    if lost:
        problems.append(f"{len(lost)} input records are in neither silver nor quarantine: {_listed(lost)}")
    invented = sorted(r for r in seen if r not in expected)
    if invented:
        problems.append(f"{len(invented)} output records are not in the input: {_listed(invented)}")
    dup_input = sorted(r for r, n in expected.items() if n > 1)
    if dup_input:
        problems.append(f"input record_ref values are not unique: {_listed(dup_input)}")
    total_in = sum(t.num_rows for t in inputs.values())
    if not problems and silver.num_rows + quarantine.num_rows != total_in:
        problems.append(f"silver {silver.num_rows} + quarantine {quarantine.num_rows} != input {total_in}")
    return problems


def _schema_problems(name: str, table: pa.Table, schema: pa.Schema) -> list[str]:
    got = [(f.name, type_name(f.type)) for f in table.schema]
    want = [(f.name, type_name(f.type)) for f in schema]
    if got == want:
        return []
    detail = [f"column {i + 1}: got {g}, expected {w}" for i, (g, w) in enumerate(zip(got, want, strict=False)) if g != w]
    if len(got) != len(want):
        detail.append(f"{len(got)} columns, expected {len(want)}")
    return [f"{name} schema differs from plan['output']: " + "; ".join(detail[:MAX_LISTED])]


def output_problems(plan: Mapping[str, Any], inputs: Mapping[str, pa.Table], silver: pa.Table,
                    quarantine: pa.Table) -> list[str]:
    """Schema, conservation, reason-code vocabulary and precedence, flag vocabulary and flag scope of one entity."""
    problems = _schema_problems("silver", silver, silver_schema(plan)) + \
        _schema_problems("quarantine", quarantine, quarantine_schema())
    if problems:
        return problems  # the content checks below read these columns
    problems += conservation_problems(inputs, silver, quarantine)
    reason = {rc["code"]: rc for rc in plan["reason_codes"]}
    quarantine_codes = {c for c, rc in reason.items() if rc["action"] == "QUARANTINE"}
    flag_codes = {c for c, rc in reason.items() if rc["action"] == "FLAG"}
    rule_order = {r["id"]: i for i, r in enumerate(plan["rules"])}
    rule_reason = {r["id"]: r["reason_code"] for r in plan["rules"]}
    rank = {code: i for i, code in enumerate(plan["precedence"])}
    bad: list[str] = []
    for row in quarantine.to_pylist():
        ref, code, rule_ids = row["record_ref"], row["reason_code"], row["rule_ids"] or []
        if code not in quarantine_codes:
            bad.append(f"{ref}: reason_code {code!r} is not a QUARANTINE code of the pack")
        elif not rule_ids or any(r not in rule_order for r in rule_ids) or len(set(rule_ids)) != len(rule_ids):
            bad.append(f"{ref}: rule_ids {rule_ids} must be distinct plan rule ids and not empty")
        elif rule_ids != sorted(rule_ids, key=rule_order.__getitem__):
            bad.append(f"{ref}: rule_ids {rule_ids} are not in plan rule order")
        else:
            expected = min((rule_reason[r] for r in rule_ids), key=lambda c: rank.get(c, len(rank)))
            if code != expected:
                bad.append(f"{ref}: primary reason_code is {code}, precedence gives {expected} for rules {rule_ids}")
        try:
            if not isinstance(json.loads(row["raw_values"] or ""), dict):
                bad.append(f"{ref}: raw_values is not a JSON object")
        except ValueError:
            bad.append(f"{ref}: raw_values is not valid JSON")
    if bad:
        problems.append(f"{len(bad)} quarantine rows break the reason-code rules: {_listed(bad)}")
    allowed_by_table = {s["table_id"]: {f["reason_code"] for f in s["flags"]} for s in plan["sources"]}
    bad = []
    for row in silver.to_pylist():
        flags = row["flags"] or []
        outside = [f for f in flags if f not in flag_codes or f not in allowed_by_table.get(row["source_table"], set())]
        if outside or flags != sorted(set(flags)):
            bad.append(f"{row['record_ref']}: flags {flags} (allowed for {row['source_table']}: "
                       f"{sorted(allowed_by_table.get(row['source_table'], set()))}, must be sorted and distinct)")
    if bad:
        problems.append(f"{len(bad)} silver rows carry flags that do not apply: {_listed(bad)}")
    tables = {ref: tid for ref, tid in input_refs(inputs).items()}
    wrong = [r for t in (silver, quarantine) for r, s in zip(t.column("record_ref").to_pylist(),
                                                              t.column("source_table").to_pylist(), strict=True)
             if tables.get(r) not in (None, s)]
    if wrong:
        problems.append(f"{len(wrong)} rows name the wrong source_table: {_listed(wrong)}")
    return problems


def determinism_problems(silver: pa.Table, quarantine: pa.Table, silver_rerun: pa.Table,
                         quarantine_rerun: pa.Table) -> list[str]:
    problems = []
    if not silver.equals(silver_rerun):
        problems.append("silver differs between two runs on the same input (output must be deterministic)")
    if not quarantine.equals(quarantine_rerun):
        problems.append("quarantine differs between two runs on the same input (output must be deterministic)")
    return problems


def mutated_bundle(bundle: Path, work: Path) -> Path | None:
    """Copy of ``bundle`` whose output lost its first record (silver, else quarantine); None for an empty output."""
    target = work / "mutated"
    shutil.rmtree(target, ignore_errors=True)
    shutil.copytree(bundle, target)
    for name in ("silver", "quarantine"):
        table = pq.read_table(target / f"{name}.parquet")
        if table.num_rows:
            pq.write_table(table.slice(1), target / f"{name}.parquet")
            return target
    return None
