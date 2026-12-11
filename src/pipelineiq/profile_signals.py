"""Deterministic signal detector over ``profile.json``.

A signal is a data-quality observation that the profile evidences, with a stable id. Rules use
generic thresholds on measured properties only; no dataset names. The Profiler agent must account
for every signal (finding or reasoned dismissal).
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import asdict, dataclass, field
from typing import Any

TIMESTAMP_SHARE = 0.5  # same meaning as profiler.TIMESTAMP_SHARE: column counts as a timestamp
NUMERIC_SHARE = 0.5


@dataclass(frozen=True)
class Signal:
    id: str
    issue_type: str
    source_file: str
    table: str
    column: str | None
    evidence: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def detect_signals(profile: Mapping[str, Any]) -> list[Signal]:
    """All signals of a profile, numbered S001.. in a deterministic order."""
    raw: list[tuple[str, str, str, str | None, dict[str, Any]]] = []

    def add(issue: str, file: str, table: str, column: str | None, **evidence: Any) -> None:
        raw.append((issue, file, table, column, evidence))

    for f in profile["files"]:
        file = f["file_name"]
        for table, data in f["tables"].items():
            for column, c in data["columns"].items():
                _column_signals(add, file, table, column, c)
            for check in data["observations"].get("duplicate_checks", []):
                key = "+".join(check["key"])
                if check.get("duplicate_rows", 0) > 0:
                    add("duplicate_keys", file, table, None, key=check["key"],
                        duplicate_rows=check["duplicate_rows"], duplicate_key_groups=check["duplicate_key_groups"],
                        keyed_rows=check["keyed_rows"])
                if check.get("conflicting_key_groups", 0) > 0:
                    add("conflicting_duplicates", file, table, None, key=check["key"],
                        conflicting_key_groups=check["conflicting_key_groups"], label=key)
        for structure, obs in (f.get("observations") or {}).get("structures", {}).items():
            variants = obs.get("key_set_variants", [])
            if len(variants) > 1:
                add("schema_drift", file, structure, None, variants=variants, item_count=obs.get("item_count"))
            for name, values in obs.get("low_cardinality_fields", {}).items():
                if len(values) > 1:
                    add("mixed_units", file, structure, name, distinct_values=values)

    for rel in profile.get("relationships", []):
        if rel.get("missing_in_b_count", 0) > 0:
            a, b = rel["from"], rel["to"]
            evidence = {"to": f"{b['source_file']}/{b['table']}.{b['column']}",
                        "a_distinct": rel["a_distinct"], "missing_in_b": rel["missing_in_b_count"]}
            if "missing_examples" in rel:
                evidence["missing_examples"] = rel["missing_examples"]
            add("orphan_references", a["source_file"], a["table"], a["column"], **evidence)

    return [Signal(f"S{n:03d}", issue, file, table, column, evidence)
            for n, (issue, file, table, column, evidence) in enumerate(raw, start=1)]


def _column_signals(add: Any, file: str, table: str, column: str, c: Mapping[str, Any]) -> None:
    rows = c.get("row_count", 0)
    blanks = c.get("null_count", 0) + c.get("blank_count", 0)
    if blanks > 0:
        add("missing_values", file, table, column, blank_or_null_rows=blanks, row_count=rows,
            share=round(blanks / rows, 6) if rows else 0.0)
    if c.get("padded_share", 0) > 0:
        add("whitespace_padding", file, table, column, padded_share=c["padded_share"])
    if c.get("datetime_shaped_unparseable", 0) > 0:
        add("invalid_dates", file, table, column, unparseable_rows=c["datetime_shaped_unparseable"],
            examples=c.get("datetime_unparseable_examples", []))
    formats = c.get("datetime_formats", {})
    mixed_kinds = c.get("numeric_share", 0) > 0 and c.get("datetime_share", 0) > 0
    if len(formats) > 1 or mixed_kinds:
        add("mixed_date_formats", file, table, column, datetime_formats=formats,
            numeric_share=c.get("numeric_share", 0), datetime_share=c.get("datetime_share", 0))
    is_timestamp = c.get("datetime_share", 0) >= TIMESTAMP_SHARE
    if (not c.get("sensitive") and not is_timestamp and c.get("numeric_share", 0) >= NUMERIC_SHARE
            and "numeric_min" in c):
        add("outlier_candidates", file, table, column, numeric_min=c["numeric_min"], numeric_max=c["numeric_max"])


def signals_prompt(signals: list[Signal], inventory: Any | None = None) -> str:
    """One compact line per signal; with an inventory, locations are column or table ids."""
    lines = []
    for s in signals:
        where = f"{s.source_file}/{s.table}.{s.column or '*'}"
        if inventory is not None:
            where = inventory.locate(s.source_file, s.table, s.column) or where
        evidence = ", ".join(f"{k}={_short(v)}" for k, v in s.evidence.items())
        lines.append(f"{s.id} {s.issue_type} {where} | {evidence}")
    return "\n".join(lines)


def _short(value: Any) -> str:
    text = str(value)
    return text if len(text) <= 120 else text[:117] + "..."
