"""Deterministic inventory of every profiled table and column with stable ids (T01.., C001..).

Agents refer to columns by id so that names are never retyped from memory; code maps ids back to
file, table and column names.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

TIMESTAMP_SHARE = 0.5
NUMERIC_SHARE = 0.5


@dataclass(frozen=True)
class TableEntry:
    id: str
    source_file: str
    table: str
    row_count: int

    @property
    def ref(self) -> str:
        return f"{self.source_file}/{self.table}"


@dataclass(frozen=True)
class ColumnEntry:
    id: str
    table_id: str
    source_file: str
    table: str
    column: str
    type_hint: str

    @property
    def label(self) -> str:
        return f"{self.source_file}/{self.table}.{self.column}"


class Inventory:
    def __init__(self, profile: Mapping[str, Any]) -> None:
        self.tables: list[TableEntry] = []
        self.columns: list[ColumnEntry] = []
        for f in profile["files"]:
            for table, data in f["tables"].items():
                entry = TableEntry(f"T{len(self.tables) + 1:02d}", f["file_name"], table, data["row_count"])
                self.tables.append(entry)
                for column, stats in data["columns"].items():
                    self.columns.append(ColumnEntry(
                        f"C{len(self.columns) + 1:03d}", entry.id, f["file_name"], table, column, _type_hint(stats)))
        self.table_by_id = {t.id: t for t in self.tables}
        self.column_by_id = {c.id: c for c in self.columns}
        self._column_ids = {(c.source_file, c.table, c.column): c.id for c in self.columns}
        self._table_ids = {(t.source_file, t.table): t.id for t in self.tables}

    def column_id(self, source_file: str, table: str, column: str) -> str | None:
        return self._column_ids.get((source_file, table, column))

    def table_id(self, source_file: str, table: str) -> str | None:
        return self._table_ids.get((source_file, table))

    def locate(self, source_file: str, table: str, column: str | None) -> str | None:
        """Id for a signal location; nested-source structures fall back to the file's matching column or table."""
        if column:
            exact = self.column_id(source_file, table, column)
            if exact:
                return exact
            same_file = [c.id for c in self.columns if c.source_file == source_file and c.column == column]
            return same_file[0] if same_file else None
        exact_table = self.table_id(source_file, table)
        if exact_table:
            return exact_table
        in_file = [t.id for t in self.tables if t.source_file == source_file]
        return in_file[0] if in_file else None

    def id_range(self) -> str:
        return f"{self.columns[0].id}..{self.columns[-1].id}" if self.columns else "(none)"

    def prompt(self) -> str:
        """Compact listing: one header per table, then ``C001 name type-hint`` lines."""
        lines: list[str] = []
        for t in self.tables:
            lines.append(f"{t.id} {t.ref} rows={t.row_count}")
            lines += [f"  {c.id} {c.column} {c.type_hint}" for c in self.columns if c.table_id == t.id]
        return "\n".join(lines)


def _type_hint(stats: Mapping[str, Any]) -> str:
    if stats.get("sensitive"):
        return "sensitive"
    if stats.get("datetime_share", 0) >= TIMESTAMP_SHARE:
        return "timestamp"
    if stats.get("numeric_share", 0) >= NUMERIC_SHARE:
        return "number"
    return "text"
