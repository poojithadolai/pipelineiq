"""Deterministic Gold gates: platform checks on a Gold output that no agent can grade itself on.

Per kind: exact schema, the (key, day) rows and slot counts of the platform grid, energy conservation per key against
silver, charge totals and label amounts adding up, gap rows = expected - present with reasons from the vocabulary and
quarantined reasons consistent with the placed quarantine keys. Determinism is checked on two runs.
"""

from __future__ import annotations

import math
import shutil
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from pipelineiq.codegen.gold_contract import (
    COMPLETE,
    DAY_COLUMN,
    EXPECTED,
    PRESENT,
    PRICED,
    QUARANTINE_INPUT_SUFFIX,
    REASON_COLUMN,
    REASON_SEPARATOR,
)
from pipelineiq.codegen.gold_grid import Grid, as_instant, build_grid, day_of
from pipelineiq.codegen.gold_plan import schema_from_listing
from pipelineiq.codegen.silver_gates import _listed, _schema_problems
from pipelineiq.rulepack import GAP_QUARANTINED, GAP_REASON_CLASSES

REL_TOL = 1e-9
ABS_TOL = 1e-9


def close(a: float | None, b: float | None) -> bool:
    return a is not None and b is not None and math.isclose(a, b, rel_tol=REL_TOL, abs_tol=ABS_TOL)


def grid_for(plan: Mapping[str, Any], inputs: Mapping[str, pa.Table]) -> Grid:
    return build_grid(plan, inputs[plan["measure"]["entity"]].to_pylist(),
                      inputs[plan["population"]["entity"]].to_pylist())


def _daily_problems(plan: Mapping[str, Any], grid: Grid, rows: list[dict[str, Any]]) -> list[str]:
    key = plan["measure"]["key"]
    want = [(k, d, len(slots), len([s for s in slots if s in grid.values.get(k, {})]))
            for k in sorted(grid.expected) for d, slots in sorted(grid.by_day(k).items())]
    got = [(r[key], r[DAY_COLUMN], r[EXPECTED], r[PRESENT]) for r in rows]
    if [w[:2] for w in want] != [g[:2] for g in got]:
        missing = sorted(set(w[:2] for w in want) - set(g[:2] for g in got))
        extra = sorted(set(g[:2] for g in got) - set(w[:2] for w in want))
        problem = "rows must be exactly one per (key, day) with expected slots, sorted by key then day"
        details = ([f"missing {_listed(missing)}"] if missing else []) + ([f"unexpected {_listed(extra)}"] if extra else [])
        return [f"{problem}: " + ("; ".join(details) or "order differs")]
    bad = [f"{w[0]} {w[1]}: expected/present {g[2]}/{g[3]}, grid {w[2]}/{w[3]}" for w, g in zip(want, got, strict=True)
           if (w[2], w[3]) != (g[2], g[3])]
    return [f"{len(bad)} rows have wrong {EXPECTED}/{PRESENT} counts: {_listed(bad)}"] if bad else []


def _measure_problems(plan: Mapping[str, Any], grid: Grid, rows: list[dict[str, Any]]) -> list[str]:
    key, value = plan["measure"]["key"], plan["columns"]["value"]
    problems = []
    totals: dict[Any, float] = {}
    for r in rows:
        totals[r[key]] = totals.get(r[key], 0.0) + (r[value] or 0.0)
    inconsistent = [f"{r[key]} {r[DAY_COLUMN]}" for r in rows if r[COMPLETE] != (r[PRESENT] == r[EXPECTED])]
    if inconsistent:
        problems.append(f"{len(inconsistent)} rows have {COMPLETE} inconsistent with the counts: {_listed(inconsistent)}")
    keys = sorted(set(grid.values) | set(totals))
    off = [f"{k}: gold {totals.get(k, 0.0)!r} != silver {sum(grid.values.get(k, {}).values())!r}" for k in keys
           if not close(totals.get(k, 0.0), sum(grid.values.get(k, {}).values()))]
    if off:
        problems.append(f"energy conservation broken for {len(off)} keys (gold sum != silver sum over present slots): "
                        f"{_listed(off)}")
    return problems


def _charge_problems(plan: Mapping[str, Any], rows: list[dict[str, Any]]) -> list[str]:
    c = plan["columns"]
    fixed = c["fixed"] if plan["pricing"].get("daily_fixed") else None
    bad = []
    for r in rows:
        where = f"{r[plan['measure']['key']]} {r[DAY_COLUMN]}"
        labels, amounts = r[c["labels"]] or [], r[c["label_amounts"]] or []
        if r[PRICED] > r[PRESENT]:
            bad.append(f"{where}: {PRICED} > {PRESENT}")
        if r[COMPLETE] != (r[PRESENT] == r[EXPECTED] and r[PRICED] == r[PRESENT]):
            bad.append(f"{where}: {COMPLETE} is inconsistent with the counts")
        if labels != sorted(set(labels)) or len(labels) != len(amounts) or any(a is None for a in amounts):
            bad.append(f"{where}: labels must be sorted, distinct and aligned with non-null amounts")
        elif not close(sum(amounts), r[c["total"]]):
            bad.append(f"{where}: label amounts add up to {sum(amounts)!r}, total is {r[c['total']]!r}")
        if not close(r[c["total"]], (r[c["energy"]] or 0.0) + ((r[fixed] or 0.0) if fixed else 0.0)):
            bad.append(f"{where}: total != energy + fixed")
    return [f"{len(bad)} charge rows break the charge invariants: {_listed(bad)}"] if bad else []


def _gap_problems(plan: Mapping[str, Any], grid: Grid, rows: list[dict[str, Any]],
                  inputs: Mapping[str, pa.Table]) -> list[str]:
    key, ts = plan["measure"]["key"], plan["measure"]["timestamp"]
    want = [(k, s) for k in sorted(grid.expected) for s in grid.missing(k)]
    got = [(r[key], as_instant(r[ts], grid.tz)) for r in rows]
    problems = []
    if want != got:
        missing, extra = sorted(set(want) - set(got)), sorted(set(got) - set(want))
        detail = ([f"missing {len(missing)}: {_listed(missing)}"] if missing else []) + \
            ([f"not missing or not expected {len(extra)}: {_listed(extra)}"] if extra else [])
        problems.append("gap rows must be exactly the expected slots without a silver row, sorted by key then slot: "
                        + ("; ".join(detail) or "order differs"))
    codes = set(plan["quarantine_precedence"])
    rank = {c: i for i, c in enumerate(plan["quarantine_precedence"])}
    placed: dict[tuple[Any, Any], list[str]] = {}
    quarantine = inputs.get(plan["measure"]["entity"] + QUARANTINE_INPUT_SUFFIX)
    for q in quarantine.to_pylist() if quarantine is not None else []:
        if q[key] is not None and q[ts] is not None:
            placed.setdefault((q[key], as_instant(q[ts], grid.tz)), []).append(q["reason_code"])
    quarantined_first = plan["gap_reasons"]["precedence"][0] == GAP_QUARANTINED
    bad = []
    for r, (k, s) in zip(rows, got, strict=False):
        reason = r[REASON_COLUMN] or ""
        cls, _, code = reason.partition(REASON_SEPARATOR)
        where = f"{k} {s}"
        if cls not in GAP_REASON_CLASSES or (cls == GAP_QUARANTINED) != bool(code) or (code and code not in codes):
            bad.append(f"{where}: reason {reason!r} is not in the vocabulary")
            continue
        if s is not None and r[DAY_COLUMN] != day_of(s, grid.tz):
            bad.append(f"{where}: {DAY_COLUMN} {r[DAY_COLUMN]} is not the day of the slot")
        here = placed.get((k, s), [])
        top = min(here, key=lambda c: rank.get(c, len(rank))) if here else None
        if cls == GAP_QUARANTINED and code != top:
            bad.append(f"{where}: {reason} but the placed quarantined records give {top}")
        elif quarantined_first and top is not None and cls != GAP_QUARANTINED:
            bad.append(f"{where}: a quarantined record ({top}) exists for this slot, reason is {reason}")
    if bad:
        problems.append(f"{len(bad)} gap rows break the reason rules: {_listed(bad)}")
    return problems


def output_problems(plan: Mapping[str, Any], inputs: Mapping[str, pa.Table], gold: pa.Table) -> list[str]:
    problems = _schema_problems("gold", gold, schema_from_listing(plan["output"]))
    if problems:
        return problems
    grid = grid_for(plan, inputs)
    rows = gold.to_pylist()
    if plan["kind"] == "gap_report":
        return _gap_problems(plan, grid, rows, inputs)
    problems = _daily_problems(plan, grid, rows)
    if problems:
        return problems
    if plan["kind"] == "daily_measure":
        return _measure_problems(plan, grid, rows)
    return _charge_problems(plan, rows)


def determinism_problems(gold: pa.Table, gold_rerun: pa.Table) -> list[str]:
    return [] if gold.equals(gold_rerun) else ["gold differs between two runs on the same input (output must be "
                                               "deterministic)"]


def mutated_bundle(bundle: Path, work: Path) -> Path | None:
    """Copy of ``bundle`` whose gold output lost its first row; None for an empty output."""
    target = work / "mutated"
    shutil.rmtree(target, ignore_errors=True)
    shutil.copytree(bundle, target)
    table = pq.read_table(target / "gold.parquet")
    if not table.num_rows:
        return None
    pq.write_table(table.slice(1), target / "gold.parquet")
    return target
