"""Platform pre-step for the gap report: place the measure entity's QUARANTINED records on the grid.

A quarantine row keeps only its raw values. The key and timestamp are re-derived deterministically from them with the
Silver plan's own field handling (read_from with alternates, trim, the platform strptime formats, fraction truncation,
UTC, shift). A value that cannot be derived stays null: such a record explains no slot.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import Any

import pyarrow as pa

from pipelineiq.codegen.gold_plan import quarantine_keys_schema
from pipelineiq.rulepack import RulePack

_LONG_FRACTION = re.compile(r"(\.\d{6})\d+")


def raw_value(raw: Mapping[str, Any], descriptor: Mapping[str, Any]) -> str | None:
    """The field's text: the first non-null column of ``read_from``, trimmed when the plan says so; blank is null."""
    for column in descriptor.get("read_from") or []:
        value = raw.get(column)
        if value is not None:
            text = str(value)
            if not text.strip():
                return None  # empty or whitespace-only is null for every field
            return text.strip() if descriptor.get("trim") or descriptor.get("type") != "string" else text
    return None


def parse_timestamp(text: str | None, descriptor: Mapping[str, Any]) -> datetime | None:
    if text is None:
        return None
    text = _LONG_FRACTION.sub(r"\1", text)
    parsed: datetime | None = None
    pairs = (descriptor.get("parse") or {}).get("strptime") or []
    if pairs:
        for python_format, _ in pairs:
            try:
                parsed = datetime.strptime(text, python_format)
                break
            except ValueError:
                continue
    else:
        try:
            parsed = datetime.fromisoformat(text)
        except ValueError:
            parsed = None
    if parsed is None:
        return None
    parsed = parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)
    return parsed + timedelta(minutes=descriptor.get("shift_minutes") or 0)


def quarantine_keys(pack: RulePack, silver_plan: Mapping[str, Any], quarantine: pa.Table) -> pa.Table:
    """record_ref, source_table, reason_code, measure key, measure timestamp for each quarantined measure record."""
    m = pack.gold.measure  # type: ignore[union-attr]
    sources = {s["table_id"]: {f["field"]: f for f in s["fields"]} for s in silver_plan["sources"]}
    rows = []
    for q in quarantine.to_pylist():
        fields = sources.get(q["source_table"], {})
        try:
            raw = json.loads(q["raw_values"] or "{}")
        except ValueError:
            raw = {}
        key_desc, ts_desc = fields.get(m.key), fields.get(m.timestamp)
        key = raw_value(raw, key_desc) if key_desc and not key_desc.get("absent") else None
        ts = parse_timestamp(raw_value(raw, ts_desc), ts_desc) if ts_desc and not ts_desc.get("absent") else None
        rows.append({"record_ref": q["record_ref"], "source_table": q["source_table"], "reason_code": q["reason_code"],
                     m.key: key, m.timestamp: ts})
    return pa.Table.from_pylist(rows, schema=quarantine_keys_schema(pack))
