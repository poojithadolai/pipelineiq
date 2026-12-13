"""Logical table identity: which table of a new delivery is "the same table" as one of an earlier delivery.

A delivery names its files with periods (``readings_20130327_20130405.csv``), so identity ignores digit-only name parts:
identity = (file-name stem without its digit-only parts, extension, sheet/table path).
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from pathlib import Path

_SEPARATORS = re.compile(r"[_\-. ]+")


def normalize_stem(file_name: str) -> str:
    """Lower-case stem with every digit-only part removed (``a_b_20130327_20130405.csv`` gives ``a_b``)."""
    stem = Path(file_name).stem.lower()
    parts = [p for p in _SEPARATORS.split(stem) if p and not p.isdigit()]
    return "_".join(parts) or stem


def logical_table_id(file_name: str, table: str) -> str:
    return f"{normalize_stem(file_name)}|{Path(file_name).suffix.lower().lstrip('.')}|{table}"


def match_tables(previous: Iterable[tuple[str, str]], current: Iterable[tuple[str, str]]) -> dict[str, dict[str, tuple[str, str]]]:
    """Pair tables ``(file_name, table)`` of two deliveries by logical identity.

    Returns ``{"pairs": {logical_id: ((old file, old table), (new file, new table))}, "only_previous": ..., "only_current": ...}``
    shaped as dicts keyed by logical id. An identity that is not unique on either side is ambiguous: it is never paired
    and is reported on both sides, so the caller falls back to full planning instead of guessing.
    """
    def index(tables: Iterable[tuple[str, str]]) -> dict[str, list[tuple[str, str]]]:
        found: dict[str, list[tuple[str, str]]] = {}
        for t in tables:
            found.setdefault(logical_table_id(*t), []).append(t)
        return found

    old, new = index(previous), index(current)
    pairs = {k: (old[k][0], new[k][0]) for k in old if k in new and len(old[k]) == 1 and len(new[k]) == 1}
    return {"pairs": pairs,
            "only_previous": {k: v[0] for k, v in old.items() if k not in pairs},
            "only_current": {k: v[0] for k, v in new.items() if k not in pairs}}


def identity_of(pairs: Mapping[str, tuple[tuple[str, str], tuple[str, str]]], new_table: tuple[str, str]) -> str | None:
    return next((k for k, (_, n) in pairs.items() if n == new_table), None)
