"""Deterministic profiler: statistics and observations for every landed table, no LLM.

Reads each landed file with :func:`pipelineiq.readers.read_source` and writes
``<STORAGE_ROOT>/profile/run_id=<id>/profile.json``. Values that leave the profiler (top values,
invalid-date examples, sample rows) pass through the masking gate; columns the PII policy marks
sensitive expose counts only.
"""

from __future__ import annotations

import json
from collections import Counter
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol

import polars as pl

from pipelineiq.landing import LandedFile, LandingResult
from pipelineiq.masking import MaskedSample, MaskingGate, MaskResult
from pipelineiq.readers import LINEAGE_COLUMNS, detect_format, read_source
from pipelineiq.settings import Settings

TOP_N = 5
SAMPLE_ROWS = 5
DATETIME_FORMATS = (
    "%Y-%m-%d %H:%M:%S%.f",
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d %H:%M:%S%.f%:z",
    "%Y-%m-%d %H:%M:%S%:z",
    "%Y-%m-%dT%H:%M:%S%.fZ",
    "%Y-%m-%dT%H:%M:%SZ",
    "%Y-%m-%dT%H:%M:%S%.f%:z",
    "%Y-%m-%dT%H:%M:%S%:z",
    "%Y-%m-%dT%H:%M:%S%.f",
    "%Y-%m-%dT%H:%M:%S",
    "%Y-%m-%d",
    "%d/%m/%Y %H:%M:%S",
    "%d/%m/%Y %H:%M",
    "%d/%m/%Y",
    "%d-%m-%Y",
    "%d %b %Y",
    "%d %B %Y",
    *(f"%d{sep}%b{sep}%Y{time}" for sep in ("-", "/", " ") for time in (" %H:%M:%S", " %H:%M", "")
      if sep != " " or time),  # a bare "%d %b %Y" is already listed above
)
_DATE_SHAPE = r"^(?:\d{1,4}[-/]\d{1,2}[-/]\d{1,4}|\d{1,2}[-/ ][A-Za-z]{3,9}[-/ ]\d{4})"
# Structural thresholds: measured properties only, never column or file names.
TIMESTAMP_SHARE = 0.5  # share of parseable values that makes a column timestamp-like
KEY_TIMESTAMP_MIN_DISTINCT_RATIO = 0.05  # below this a timestamp column is batch-level, not a row key
CATEGORY_MAX_DISTINCT_RATIO = 0.5  # string columns up to this distinct ratio can group a key
UNIQUE_MIN_DISTINCT_RATIO = 0.9  # near-unique columns are candidate keys
RELATIONSHIP_MIN_OVERLAP = 0.5  # share of A's distinct values found in B
RELATIONSHIP_MIN_COMMON = 2  # distinct values A and B must share (filters coincidental single-code overlaps)
KEYED_MIN_DISTINCT_RATIO = 0.3  # B is a keyed table (few rows per key, e.g. versions), not a fact table
MAX_EXAMPLES = 5
JSON_MAX_DISTINCT = 10


class ProfilerGate(Protocol):
    """What the profiler needs from the masking gate."""

    def is_sensitive(self, column: str) -> bool: ...

    def mask_value(self, value: str | None, column: str | None = None) -> MaskResult: ...

    def mask_table_sample(self, df: pl.DataFrame, n: int = ...) -> MaskedSample: ...


@dataclass(frozen=True)
class ProfileResult:
    """Outcome of a profiling run."""

    run_id: str
    profile_path: Path
    profile: dict[str, Any]
    masked_entity_counts: dict[str, int]

    @property
    def masked_entities_total(self) -> int:
        return sum(self.masked_entity_counts.values())


def _parse_datetimes(values: pl.Series) -> tuple[dict[str, int], pl.Series, pl.Series]:
    """Try formats in order; return per-format counts, parsed naive-UTC values, unparsed values."""
    counts: dict[str, int] = {}
    parsed: list[pl.Series] = []
    remaining = values
    for fmt in DATETIME_FORMATS:
        if remaining.is_empty():
            break
        got = remaining.str.to_datetime(fmt, strict=False, time_unit="us")
        ok = got.is_not_null()
        if ok.any():
            hit = got.filter(ok)
            if getattr(hit.dtype, "time_zone", None):
                hit = hit.dt.convert_time_zone("UTC").dt.replace_time_zone(None)
            parsed.append(hit)
            counts[fmt] = int(ok.sum())
            remaining = remaining.filter(~ok)
    all_parsed = pl.concat(parsed) if parsed else pl.Series([], dtype=pl.Datetime("us"))
    return counts, all_parsed, remaining


def _profile_column(series: pl.Series, sensitive: bool, column: str, gate: ProfilerGate,
                    masked: Counter[str]) -> dict[str, Any]:
    rows = series.len()
    stripped = series.str.strip_chars()
    blank = stripped.is_null() | (stripped == "")
    non_blank = series.filter(~blank)
    stripped_nb = stripped.filter(~blank)
    nb = non_blank.len()
    padded = int((non_blank != stripped_nb).sum())

    def share(count: int) -> float:
        return round(count / nb, 6) if nb else 0.0

    numbers = stripped_nb.cast(pl.Float64, strict=False)
    numeric_ok = numbers.is_not_null() & numbers.is_finite()
    numeric = numbers.filter(numeric_ok)
    formats, parsed, unparsed = _parse_datetimes(stripped_nb.filter(~numeric_ok))
    shaped_bad = unparsed.filter(unparsed.str.contains(_DATE_SHAPE))

    profile: dict[str, Any] = {
        "row_count": rows,
        "null_count": series.null_count(),
        "blank_count": int(blank.sum()) - series.null_count(),
        "blank_share": round(int(blank.sum()) / rows, 6) if rows else 0.0,
        "has_leading_trailing_space": padded > 0,
        "padded_share": share(padded),
        "numeric_share": share(numeric.len()),
        "datetime_share": share(parsed.len()),
        "datetime_formats": formats,
        "datetime_shaped_unparseable": shaped_bad.len(),
        "distinct_count": series.drop_nulls().n_unique(),
        "sensitive": sensitive,
    }
    if not sensitive and numeric.len():
        decimals = stripped_nb.filter(numeric_ok).str.extract(r"\.(\d+)", 1).str.len_chars().max()
        profile.update(
            numeric_min=float(numeric.min()),
            numeric_max=float(numeric.max()),
            max_decimal_places=int(decimals or 0),
        )
    if not sensitive and parsed.len():
        profile.update(datetime_min=str(parsed.min()), datetime_max=str(parsed.max()))
    if not sensitive and shaped_bad.len():
        examples = []
        for value in shaped_bad.unique().sort().head(TOP_N).to_list():
            result = gate.mask_value(value, column)
            masked.update(result.entity_counts)
            examples.append(result.text)
        profile["datetime_unparseable_examples"] = examples

    counts = series.drop_nulls().value_counts().sort(["count", series.name], descending=[True, False])
    top: list[dict[str, Any]] = []
    for value, count in counts.head(TOP_N).select(series.name, "count").iter_rows():
        if sensitive:
            top.append({"count": count})
        else:
            result = gate.mask_value(value, column)
            masked.update(result.entity_counts)
            top.append({"value": result.text, "count": count})
    profile["top_values"] = top
    return profile


def _is_measurement(col: dict[str, Any]) -> bool:
    return col["numeric_share"] >= 0.5 and col.get("max_decimal_places", 0) > 0


def _is_timestamp(col: dict[str, Any]) -> bool:
    return col["datetime_share"] >= TIMESTAMP_SHARE


def _candidate_keys(df: pl.DataFrame, columns: dict[str, dict[str, Any]]) -> list[list[str]]:
    """Category x row-level timestamp pairs, plus near-unique columns (measured, not named)."""
    rows = df.height
    if not rows:
        return []
    usable = [c for c in columns if not columns[c]["sensitive"]]
    ratio = {c: columns[c]["distinct_count"] / rows for c in usable}
    stamps = [c for c in usable if _is_timestamp(columns[c]) and ratio[c] >= KEY_TIMESTAMP_MIN_DISTINCT_RATIO]
    categories = [
        c for c in usable
        if not _is_timestamp(columns[c]) and columns[c]["numeric_share"] < 0.5
        and 0 < ratio[c] <= CATEGORY_MAX_DISTINCT_RATIO
    ]
    keys = [[c, t] for c in categories for t in stamps]
    keys += [
        [c] for c in usable
        if ratio[c] >= UNIQUE_MIN_DISTINCT_RATIO and not _is_measurement(columns[c])
    ]
    return keys


def _duplicate_checks(df: pl.DataFrame, columns: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    """Duplicate counts on candidate keys, with conflicts judged on the other numeric columns."""
    checks: list[dict[str, Any]] = []
    for key in _candidate_keys(df, columns):
        values = [
            c for c in columns
            if c not in key and not columns[c]["sensitive"]
            and columns[c]["numeric_share"] >= 0.5 and not _is_timestamp(columns[c])
        ]
        frame = df.select([pl.col(c).str.strip_chars().alias(c) for c in key + values])
        frame = frame.filter(pl.all_horizontal([pl.col(c).is_not_null() & (pl.col(c) != "") for c in key]))
        aggs = [pl.len().alias("n")]
        if values:
            aggs.append(pl.struct(values).n_unique().alias("variants"))
        groups = frame.group_by(key).agg(aggs)
        dup = groups.filter(pl.col("n") > 1)
        checks.append(
            {
                "key": key,
                "keyed_rows": frame.height,
                "duplicate_rows": int((dup["n"] - 1).sum() or 0),
                "duplicate_key_groups": dup.height,
                "conflicting_key_groups": int((dup["variants"] > 1).sum()) if values and dup.height else 0,
            }
        )
    return checks


def _ranges(columns: dict[str, dict[str, Any]]) -> dict[str, dict[str, Any]]:
    ranges: dict[str, dict[str, Any]] = {}
    for name, col in columns.items():
        if col["sensitive"]:
            continue
        if _is_timestamp(col) and "datetime_min" in col:
            ranges[name] = {"kind": "datetime", "min": col["datetime_min"], "max": col["datetime_max"]}
        elif col["numeric_share"] >= 0.5 and "numeric_min" in col:
            ranges[name] = {"kind": "number", "min": col["numeric_min"], "max": col["numeric_max"]}
    return ranges


def _json_structures(payload: Any) -> dict[str, list[dict[str, Any]]]:
    """Every list of objects in a JSON document, keyed by its path (e.g. ``a[].b[]``)."""
    found: dict[str, list[dict[str, Any]]] = {}

    def walk(node: Any, path: str) -> None:
        if isinstance(node, dict):
            for key, value in node.items():
                walk(value, f"{path}.{key}" if path else key)
        elif isinstance(node, list):
            items = [item for item in node if isinstance(item, dict)]
            if items:
                found.setdefault(f"{path}[]", []).extend(items)
                for item in items:
                    for key, value in item.items():
                        walk(value, f"{path}[].{key}")

    walk(payload, "")
    return found


def _json_observations(path: Path, gate: ProfilerGate, masked: Counter[str]) -> dict[str, Any]:
    """Schema-drift (key-set variants) and low-cardinality field values per list of objects."""
    payload = json.loads(path.read_text(encoding="utf-8"))
    structures: dict[str, Any] = {}
    for where, items in _json_structures(payload).items():
        variants = Counter(tuple(sorted(item)) for item in items)
        scalars: dict[str, Counter[str]] = {}
        for item in items:
            for key, value in item.items():
                if isinstance(value, (str, int, float, bool)) and not gate.is_sensitive(key):
                    scalars.setdefault(key, Counter())[str(value)] += 1
        low_cardinality: dict[str, dict[str, int]] = {}
        for key, counts in scalars.items():
            if len(counts) <= JSON_MAX_DISTINCT and len(counts) * 2 <= len(items):
                masked_counts: dict[str, int] = {}
                for value, n in counts.most_common():
                    result = gate.mask_value(value, key)
                    masked.update(result.entity_counts)
                    masked_counts[str(result.text)] = masked_counts.get(str(result.text), 0) + n
                low_cardinality[key] = masked_counts
        structures[where] = {
            "item_count": len(items),
            "key_set_variants": [{"keys": list(k), "count": n} for k, n in variants.most_common()],
            "low_cardinality_fields": low_cardinality,
        }
    return {"structures": structures}


TableKey = tuple[str, str]
ValueSets = dict[tuple[str, str, str], pl.Series]


def _relationship_eligible(col: dict[str, Any]) -> bool:
    return not _is_timestamp(col) and not _is_measurement(col)


def _profile_table(df: pl.DataFrame, gate: ProfilerGate, masked: Counter[str], sample_rows: int,
                   where: TableKey, value_sets: ValueSets) -> dict[str, Any]:
    columns = {
        c: _profile_column(df[c], gate.is_sensitive(c), c, gate, masked)
        for c in df.columns
        if c not in LINEAGE_COLUMNS
    }
    for name, col in columns.items():
        if _relationship_eligible(col) and col["distinct_count"] >= 2:
            cleaned = df[name].str.strip_chars().drop_nulls()
            value_sets[(*where, name)] = cleaned.filter(cleaned != "").unique()
    sample = gate.mask_table_sample(df, sample_rows)
    masked.update(sample.entity_counts)
    return {
        "row_count": df.height,
        "columns": columns,
        "observations": {
            "duplicate_checks": _duplicate_checks(df, columns),
            "ranges": _ranges(columns),
        },
        "sample_rows": sample.rows,
    }


def _profile_file(landed: LandedFile, gate: ProfilerGate, masked: Counter[str], sample_rows: int,
                  value_sets: ValueSets) -> dict[str, Any]:
    fmt = detect_format(landed.landed_path)
    tables = {
        name: _profile_table(df, gate, masked, sample_rows, (landed.file_name, name), value_sets)
        for name, df in read_source(landed.landed_path).items()
    }
    return {
        "file_name": landed.file_name,
        "role": landed.role,
        "format": fmt,
        "sha256": landed.sha256,
        "size_bytes": landed.size_bytes,
        "tables": tables,
        "observations": _json_observations(landed.landed_path, gate, masked) if fmt == "json" else {},
    }


def _relationships(files: list[dict[str, Any]], value_sets: ValueSets, gate: ProfilerGate,
                   masked: Counter[str]) -> list[dict[str, Any]]:
    """Column pairs across tables where most distinct values of A appear in keyed column B.

    B may repeat its keys (versioned reference tables) but must have few rows per key. When both
    directions qualify, the direction whose target has the higher distinct ratio is kept.
    """
    stats = {
        (f["file_name"], t, c): (col, table["row_count"])
        for f in files
        for t, table in f["tables"].items()
        for c, col in table["columns"].items()
    }
    ratio = {key: values.len() / max(stats[key][1], 1) for key, values in value_sets.items()}
    candidates: dict[tuple[Any, Any], tuple[int, pl.Series]] = {}
    for b_key, b_values in value_sets.items():
        if b_values.len() < 2 or ratio[b_key] < KEYED_MIN_DISTINCT_RATIO:
            continue
        b_list = b_values.implode()
        for a_key, a_values in value_sets.items():
            if a_key[:2] == b_key[:2]:
                continue
            present = int(a_values.is_in(b_list).sum())
            if present < RELATIONSHIP_MIN_COMMON or present / a_values.len() < RELATIONSHIP_MIN_OVERLAP:
                continue
            candidates[(a_key, b_key)] = (present, a_values.filter(~a_values.is_in(b_list)).sort())

    found: list[dict[str, Any]] = []
    for (a_key, b_key), (_, missing) in candidates.items():
        if (b_key, a_key) in candidates and ratio[a_key] > ratio[b_key]:
            continue
        sensitive = stats[a_key][0]["sensitive"] or stats[b_key][0]["sensitive"]
        entry: dict[str, Any] = {
            "from": {"source_file": a_key[0], "table": a_key[1], "column": a_key[2]},
            "to": {"source_file": b_key[0], "table": b_key[1], "column": b_key[2]},
            "a_distinct": value_sets[a_key].len(),
            "missing_in_b_count": missing.len(),
        }
        if not sensitive:
            examples = []
            for value in missing.head(MAX_EXAMPLES).to_list():
                result = gate.mask_value(value, a_key[2])
                masked.update(result.entity_counts)
                examples.append(result.text)
            entry["missing_examples"] = examples
        found.append(entry)
    return found


def build_gate(landing: LandingResult, settings: Settings) -> MaskingGate:
    """Masking gate from the run's rule pack and the landed files its PII policy names."""
    pack_dir = settings.project_root / "rulepacks" / landing.rule_pack
    return MaskingGate.from_rule_pack(pack_dir, {f.file_name: f.landed_path for f in landing.files})


def profile_run(
    landing: LandingResult,
    settings: Settings,
    gate: ProfilerGate | None = None,
    sample_rows: int = SAMPLE_ROWS,
) -> ProfileResult:
    """Profile every landed file and write ``profile.json`` for the run."""
    gate = gate or build_gate(landing, settings)
    masked: Counter[str] = Counter()
    value_sets: ValueSets = {}
    files = [_profile_file(f, gate, masked, sample_rows, value_sets) for f in landing.files]
    profile = {
        "run_id": landing.run_id,
        "rule_pack": landing.rule_pack,
        "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "files": files,
        "relationships": _relationships(files, value_sets, gate, masked),
        "masking": {"entity_counts": dict(masked), "total": sum(masked.values())},
    }
    out_dir = settings.storage_root / "profile" / f"run_id={landing.run_id}"
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / "profile.json"
    path.write_text(json.dumps(profile, indent=2, ensure_ascii=False), encoding="utf-8")
    return ProfileResult(landing.run_id, path, profile, dict(masked))
