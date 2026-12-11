"""Platform pre-step of Silver: mask personal data and free text, add ``_seq`` and the ``_masked__<CODE>`` flags.

Deterministic code, never an LLM. The generated transform only ever sees the masked values, so neither Silver nor
the quarantine can hold a value the masking gate would have replaced.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import pyarrow as pa

from pipelineiq.codegen.silver_contract import INPUT_SEQ
from pipelineiq.codegen.silver_plan import MASKED_ROLES
from pipelineiq.rulepack import FieldRole

WHOLE_VALUE_MASK = "<MASKED>"  # personal data in a column the PII policy does not know


def _mask_column(gate: Any, column: str, values: list[str | None], role: str) -> list[str | None]:
    cache: dict[str, str] = {}
    out: list[str | None] = []
    for value in values:
        if value is None or not value.strip():
            out.append(value)
            continue
        if value not in cache:
            if role == FieldRole.PERSONAL_DATA.value and not gate.is_sensitive(column):
                cache[value] = WHOLE_VALUE_MASK
            else:
                cache[value] = gate.mask_value(value, column).text or ""
        out.append(cache[value])
    return out


def prepare_inputs(plan: Mapping[str, Any], bronze: Mapping[str, pa.Table], gate: Any) -> dict[str, pa.Table]:
    """Masked, sequenced inputs of one entity, keyed by table id in plan source order."""
    prepared: dict[str, pa.Table] = {}
    offset = 0
    masked_roles = {r.value for r in MASKED_ROLES}
    for source in plan["sources"]:
        table = bronze[source["table_id"]]
        columns = {name: table.column(name).to_pylist() for name in table.column_names}
        roles = {c: f["role"] for f in source["fields"] if not f.get("absent") and f["role"] in masked_roles
                 for c in f["read_from"]}
        changed: dict[str, list[bool]] = {}
        for column, role in roles.items():
            if column not in columns:
                continue
            raw = columns[column]
            masked = _mask_column(gate, column, raw, role)
            changed[column] = [m != r for m, r in zip(masked, raw, strict=True)]
            columns[column] = masked
        n = table.num_rows
        out = {name: pa.array(values, type=table.schema.field(name).type) for name, values in columns.items()}
        out[INPUT_SEQ] = pa.array(range(offset, offset + n), type=pa.int64())
        for flag in source["flags"]:
            if flag.get("input_column"):
                per_column = [changed[c] for c in flag["columns"] if c in changed]
                out[flag["input_column"]] = pa.array(
                    [any(row) for row in zip(*per_column, strict=True)] if per_column else [False] * n, type=pa.bool_())
        prepared[source["table_id"]] = pa.table(out)
        offset += n
    return prepared
