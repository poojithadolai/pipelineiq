"""Run equivalence check: do two runs that processed the same data under different schemas give the same results?

Reads lake outputs only. Silver: same record_refs, equal canonical values (floats within 1e-9) and flags. Quarantine: same
record_refs, primary reason and rule ids. Gold: equal tables (floats within 1e-6). Bronze: row counts and record_refs only
(column names legitimately differ). Also lists Silver columns only the candidate has and the columns the candidate's spec
dropped from Silver on purpose, with the logged reason.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from pipelineiq.settings import Settings

LINEAGE = {"record_ref", "source_table", "source_file", "locator", "load_ts", "run_id"}
SILVER_TOL, GOLD_TOL = 1e-9, 1e-6
MAX_SHOWN = 20
EQUIVALENCE = "equivalence.json"


def _dir(settings: Settings, layer: str, run_id: str) -> Path:
    return settings.storage_root / layer / f"run_id={run_id}"


def _tables(folder: Path) -> dict[str, Any]:
    return {p.stem: pq.read_table(p) for p in sorted(folder.glob("*.parquet"))} if folder.is_dir() else {}


def _close(a: Any, b: Any, tol: float) -> bool:
    if isinstance(a, float) or isinstance(b, float):
        if a is None or b is None:
            return a is b
        return abs(a - b) <= tol or (a != a and b != b)
    if isinstance(a, list) and isinstance(b, list):
        return len(a) == len(b) and all(_close(x, y, tol) for x, y in zip(a, b, strict=True))
    return a == b


def _rows(table: Any, key: str, drop: set[str]) -> dict[str, dict[str, Any]]:
    rows: dict[str, dict[str, Any]] = {}
    for r in table.to_pylist():
        r = {k: (sorted(v, key=str) if k in ("flags", "rule_ids") and isinstance(v, list) else v) for k, v in r.items()}
        rows[str(r[key])] = {k: v for k, v in r.items() if k not in drop}
    return rows


def _compare_keyed(base: Any, cand: Any, key: str, columns: list[str] | None, tol: float) -> tuple[list[str], list[str]]:
    """(differences, columns only the candidate has) of two tables keyed by ``key``."""
    b, c = _rows(base, key, LINEAGE - {key}), _rows(cand, key, LINEAGE - {key})
    shared = [x for x in base.schema.names if x in cand.schema.names and x not in LINEAGE and (columns is None or x in columns)]
    diffs = [f"{k}: missing in candidate" for k in sorted(b.keys() - c.keys())]
    diffs += [f"{k}: only in candidate" for k in sorted(c.keys() - b.keys())]
    for k in sorted(b.keys() & c.keys()):
        for col in shared:
            if not _close(b[k].get(col), c[k].get(col), tol):
                diffs.append(f"{k}.{col}: {b[k].get(col)!r} != {c[k].get(col)!r}")
    extra = [x for x in cand.schema.names if x not in base.schema.names and x not in LINEAGE]
    return diffs, extra


def _gold_diffs(base: Any, cand: Any) -> list[str]:
    if sorted(base.schema.names) != sorted(cand.schema.names):
        return [f"columns differ: {base.schema.names} vs {cand.schema.names}"]
    names = base.schema.names

    def canon(t: Any) -> list[dict[str, Any]]:
        return sorted(t.to_pylist(), key=lambda r: tuple(str(r[n]) for n in names if not isinstance(r[n], float)))

    b, c = canon(base), canon(cand)
    diffs = [] if len(b) == len(c) else [f"row count {len(b)} != {len(c)}"]
    for i, (x, y) in enumerate(zip(b, c, strict=False)):
        bad = [n for n in names if not _close(x[n], y[n], GOLD_TOL)]
        if bad:
            diffs.append(f"row {i} ({', '.join(str(x[n]) for n in names[:2])}): " + ", ".join(f"{n} {x[n]!r} != {y[n]!r}" for n in bad))
    return diffs


def dropped_columns(settings: Settings, run_id: str) -> list[dict[str, str]]:
    """Columns the candidate's approved spec ignores on purpose (decisions ``DX_*``), with the logged reason."""
    path = _dir(settings, "spec", run_id) / "pipeline_spec.approved.json"
    if not path.is_file():
        return []
    spec = json.loads(path.read_text(encoding="utf-8"))
    return [{"decision": d["id"], "summary": d["summary"], "reason": "; ".join(d.get("reasons") or []),
             "treatment": d.get("chosen", "")} for d in spec["decisions"] if str(d["id"]).startswith("DX_")]


def compare_runs(settings: Settings, baseline: str, candidate: str) -> dict[str, Any]:
    rows: list[dict[str, Any]] = []
    differences: list[str] = []
    extra_columns: dict[str, list[str]] = {}

    def add(layer: str, name: str, b: Any, c: Any, diffs: list[str]) -> None:
        rows.append({"layer": layer, "entity": name, "baseline_rows": b.num_rows if b is not None else None,
                     "candidate_rows": c.num_rows if c is not None else None, "differences": len(diffs)})
        differences.extend(f"{layer}/{name}: {d}" for d in diffs)

    for layer, key, columns, tol in (("bronze", "record_ref", ["record_ref"], 0.0), ("silver", "record_ref", None, SILVER_TOL),
                                     ("quarantine", "record_ref", ["reason_code", "rule_ids"], 0.0)):
        base, cand = _tables(_dir(settings, layer, baseline)), _tables(_dir(settings, layer, candidate))
        for name in sorted(base.keys() | cand.keys()):
            if name not in base or name not in cand:
                add(layer, name, base.get(name), cand.get(name), [f"present only in {'baseline' if name in base else 'candidate'}"])
                continue
            diffs, extra = _compare_keyed(base[name], cand[name], key, columns, tol)
            if layer == "silver" and extra:
                extra_columns[name] = extra
                diffs += [f"column {x} exists only in the candidate" for x in extra]
            add(layer, name, base[name], cand[name], diffs)
    base, cand = _tables(_dir(settings, "gold", baseline)), _tables(_dir(settings, "gold", candidate))
    for name in sorted(base.keys() | cand.keys()):
        if name in base and name in cand:
            add("gold", name, base[name], cand[name], _gold_diffs(base[name], cand[name]))
        else:
            add("gold", name, base.get(name), cand.get(name), [f"present only in {'baseline' if name in base else 'candidate'}"])
    if not rows:
        differences.append("no lake outputs found for either run")
    return {"baseline": baseline, "candidate": candidate, "verdict": "EQUIVALENT" if not differences else "DIFFERENT",
            "rows": rows, "difference_count": len(differences), "differences": differences[:MAX_SHOWN],
            "silver_columns_only_in_candidate": extra_columns, "dropped_columns": dropped_columns(settings, candidate)}


def write_equivalence(settings: Settings, result: dict[str, Any]) -> Path:
    path = _dir(settings, "report", result["candidate"]) / EQUIVALENCE
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(result, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
    return path
