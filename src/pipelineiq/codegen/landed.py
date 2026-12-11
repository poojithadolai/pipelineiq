"""Landed facts: row counts, record refs and a deterministic raw-value sample, computed by the deterministic readers.

These facts are the independent oracle that generated tests and the reconciliation compare Bronze against.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import polars as pl

from pipelineiq.readers import LINEAGE_COLUMNS, read_source

SAMPLE_SIZE = 25


def sample_indices(rows: int, size: int = SAMPLE_SIZE) -> list[int]:
    """Evenly spread row indexes including the first and the last row (deterministic)."""
    if rows <= size:
        return list(range(rows))
    return sorted({round(i * (rows - 1) / (size - 1)) for i in range(size)})


def landed_frame(path: Path, table: str) -> pl.DataFrame:
    frames = read_source(path)
    if table not in frames:
        raise KeyError(f"{path.name} has no table {table!r}; tables are {list(frames)}")
    return frames[table]


def landed_facts(path: Path, table: str) -> dict[str, Any]:
    """Facts about one landed table: file name, row count, locators, raw columns and a raw-value sample."""
    df = landed_frame(path, table)
    raw_columns = [c for c in df.columns if c not in LINEAGE_COLUMNS]
    locators = df["locator"].to_list()
    sample = [
        {"locator": locators[i], "values": df.row(i, named=True) | {}}
        for i in sample_indices(df.height)
    ]
    for entry in sample:
        entry["values"] = {c: entry["values"][c] for c in raw_columns}
    return {"file_name": path.name, "row_count": df.height, "locators": locators,
            "record_refs": df["record_ref"].to_list(), "columns": raw_columns, "sample": sample}


def structure_of(profile: dict[str, Any], source_file: str) -> dict[str, list[list[str]]]:
    """Array paths of a nested source with their key sets (no values)."""
    f = next(f for f in profile["files"] if f["file_name"] == source_file)
    structures = (f.get("observations") or {}).get("structures", {})
    return {path: sorted(sorted(v["keys"]) for v in obs.get("key_set_variants", []))
            for path, obs in sorted(structures.items())}


def oracle_bronze(path: Path, table: str, ctx: dict[str, str]) -> Any:
    """Expected Bronze table built by the deterministic readers (used only to check generated tests)."""
    import pyarrow as pa

    df = landed_frame(path, table)
    raw = [c for c in df.columns if c not in LINEAGE_COLUMNS]
    n = df.height
    columns = {
        "record_ref": df["record_ref"], "source_file": df["source_file"], "locator": df["locator"],
        "load_ts": pl.Series([ctx["load_ts"]] * n, dtype=pl.String),
        "run_id": pl.Series([ctx["run_id"]] * n, dtype=pl.String),
        **{c: df[c] for c in raw},
    }
    return pa.table({name: pa.array(s.to_list(), type=pa.string()) for name, s in columns.items()})
