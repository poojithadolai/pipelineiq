"""Raw source readers.

Every reader returns Polars DataFrames whose values are kept exactly as raw strings
(no type inference, trimming or cleaning) plus lineage columns:
``source_file``, ``locator`` and ``record_ref`` (= ``"<file name>|<locator>"``).
"""

from __future__ import annotations

import json
from datetime import date, datetime, time
from pathlib import Path
from typing import Any

import polars as pl

LINEAGE_COLUMNS = ("source_file", "locator", "record_ref")
_FORMATS = {".csv": "csv", ".json": "json", ".parquet": "parquet", ".pq": "parquet", ".xlsx": "xlsx"}


def detect_format(path: str | Path) -> str:
    """Return one of ``csv``, ``json``, ``parquet`` or ``xlsx`` based on the file extension."""
    suffix = Path(path).suffix.lower()
    try:
        return _FORMATS[suffix]
    except KeyError:
        raise ValueError(f"Unsupported source format {suffix!r} for {Path(path).name}") from None


def _raw(value: Any) -> str | None:
    """Render a decoded value as its raw string form; None stays null."""
    if value is None or isinstance(value, str):
        return value
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, datetime):
        return value.isoformat(sep=" ")
    if isinstance(value, (date, time)):
        return value.isoformat()
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False)
    if isinstance(value, (int, float)):
        return json.dumps(value)
    return str(value)


def _check_no_collision(columns: list[str], path: Path) -> None:
    clash = sorted(set(columns) & set(LINEAGE_COLUMNS))
    if clash:
        raise ValueError(f"{path.name} has columns that clash with lineage columns: {clash}")


def _add_lineage(df: pl.DataFrame, file_name: str, locators: list[str]) -> pl.DataFrame:
    return df.with_columns(
        pl.lit(file_name, dtype=pl.String).alias("source_file"),
        pl.Series("locator", locators, dtype=pl.String),
        pl.Series("record_ref", [f"{file_name}|{loc}" for loc in locators], dtype=pl.String),
    )


def _frame(rows: list[dict[str, str | None]], columns: list[str]) -> pl.DataFrame:
    return pl.from_dicts(rows, schema={c: pl.String for c in columns}) if rows else pl.DataFrame(
        schema={c: pl.String for c in columns}
    )


def read_csv(path: str | Path) -> pl.DataFrame:
    """Read a CSV with every value as a raw string; locator ``row=N`` (1-based data rows)."""
    path = Path(path)
    df = pl.read_csv(path, infer_schema=False)
    _check_no_collision(df.columns, path)
    return _add_lineage(df, path.name, [f"row={i}" for i in range(1, df.height + 1)])


def read_parquet(path: str | Path) -> pl.DataFrame:
    """Read Parquet and cast every column to string; locator ``row=N`` (1-based)."""
    path = Path(path)
    df = pl.read_parquet(path)
    _check_no_collision(df.columns, path)
    df = df.select(pl.all().cast(pl.String))
    return _add_lineage(df, path.name, [f"row={i}" for i in range(1, df.height + 1)])


def read_ami_json(path: str | Path) -> dict[str, pl.DataFrame]:
    """Read an AMI gateway payload into ``readings`` and ``events`` frames.

    Readings carry their batch-level fields and keep field names exactly as sent
    (``ts``/``value`` and drifted ``timestamp``/``kwh`` stay separate columns).
    Locators: ``batch=B;item=I`` for readings and ``event=E`` for events (0-based).
    """
    path = Path(path)
    with path.open(encoding="utf-8") as fh:
        payload = json.load(fh)
    if not isinstance(payload, dict):
        raise ValueError(f"{path.name}: expected a JSON object at top level")

    reading_rows: list[dict[str, str | None]] = []
    reading_locators: list[str] = []
    reading_cols: dict[str, None] = {}
    for b, batch in enumerate(payload.get("batches") or []):
        batch_fields = {k: _raw(v) for k, v in batch.items() if k != "readings"}
        for k in batch_fields:
            reading_cols.setdefault(k, None)
        for i, reading in enumerate(batch.get("readings") or []):
            clash = set(reading) & set(batch_fields)
            if clash:
                raise ValueError(f"{path.name} batch={b};item={i}: reading keys clash with batch keys {sorted(clash)}")
            row = dict(batch_fields)
            for k, v in reading.items():
                reading_cols.setdefault(k, None)
                row[k] = _raw(v)
            reading_rows.append(row)
            reading_locators.append(f"batch={b};item={i}")

    event_rows: list[dict[str, str | None]] = []
    event_cols: dict[str, None] = {}
    for event in payload.get("events") or []:
        for k in event:
            event_cols.setdefault(k, None)
        event_rows.append({k: _raw(v) for k, v in event.items()})

    for cols in (reading_cols, event_cols):
        _check_no_collision(list(cols), path)
    readings = _add_lineage(_frame(reading_rows, list(reading_cols)), path.name, reading_locators)
    events = _add_lineage(
        _frame(event_rows, list(event_cols)), path.name, [f"event={e}" for e in range(len(event_rows))]
    )
    return {"readings": readings, "events": events}


def read_xlsx(path: str | Path) -> dict[str, pl.DataFrame]:
    """Read every sheet separately; locator ``sheet=S;row=R`` with R the Excel row (header is row 1).

    Fully empty rows are skipped; row numbers are never renumbered.
    """
    from openpyxl import load_workbook

    path = Path(path)
    workbook = load_workbook(path, read_only=True, data_only=True)
    sheets: dict[str, pl.DataFrame] = {}
    try:
        for ws in workbook.worksheets:
            rows_iter = ws.iter_rows(values_only=True)
            header_row = next(rows_iter, None)
            if header_row is None:
                continue
            columns = [
                str(h) if h is not None and str(h) != "" else f"column_{n}"
                for n, h in enumerate(header_row, start=1)
            ]
            _check_no_collision(columns, path)
            rows: list[dict[str, str | None]] = []
            locators: list[str] = []
            for excel_row, values in enumerate(rows_iter, start=2):
                if values is None or all(v is None or v == "" for v in values):
                    continue
                padded = list(values) + [None] * (len(columns) - len(values))
                rows.append({c: _raw(v) for c, v in zip(columns, padded)})
                locators.append(f"sheet={ws.title};row={excel_row}")
            sheets[ws.title] = _add_lineage(_frame(rows, columns), path.name, locators)
    finally:
        workbook.close()
    return sheets


def read_source(path: str | Path) -> dict[str, pl.DataFrame]:
    """Read any supported source into named frames (``data`` for single-table files)."""
    fmt = detect_format(path)
    if fmt == "csv":
        return {"data": read_csv(path)}
    if fmt == "parquet":
        return {"data": read_parquet(path)}
    if fmt == "json":
        return read_ami_json(path)
    return read_xlsx(path)
