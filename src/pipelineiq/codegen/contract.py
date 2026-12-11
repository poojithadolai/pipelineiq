"""The Bronze contract: the exact behaviour every generated loader must have (shared by all codegen agents)."""

from __future__ import annotations

CONTRACT_VERSION = "1"
ENTRYPOINT = "load_bronze"
LINEAGE = ("record_ref", "source_file", "locator", "load_ts", "run_id")
OUTPUT_ORDER = ("record_ref", "source_file", "locator", "load_ts", "run_id")
ALLOWED_IMPORTS = (
    "polars", "pyarrow", "duckdb", "openpyxl", "json", "csv", "re", "datetime", "pathlib", "hashlib", "typing",
    "math", "itertools", "collections",
)
TEST_EXTRA_IMPORTS = ("pytest",)

BRONZE_CONTRACT = f"""\
# Bronze contract (version {CONTRACT_VERSION})
Bronze = the raw rows of ONE source table exactly as landed, plus lineage columns. Nothing is cleaned, typed,
renamed, trimmed, converted, filtered, deduplicated or reordered. Rows that look invalid or duplicated are kept.

Entry point (exact signature, module level):
    def load_bronze(source_path: str, table: dict, ctx: dict) -> "pyarrow.Table"
- source_path: absolute path of the landed file; read it, never write anything.
- table: {{"table_id", "source_file", "table", "format", "columns": [raw column names], "structure": {{...}}}}. `table["table"]`
  names the table inside the file (CSV/Parquet: "data"; JSON: the table name; Excel: the sheet title).
- ctx: {{"run_id": str, "load_ts": str}}.
Return ONE pyarrow.Table with one row per source record of that table, in source order.

Columns, in this order: record_ref, source_file, locator, load_ts, run_id, then every raw field of the table with its
name exactly as in the source. Every column has pyarrow type string.
- source_file = table["source_file"]; load_ts = ctx["load_ts"]; run_id = ctx["run_id"]; record_ref = source_file + "|" + locator.
- Raw values are strings exactly as read: null stays null; text is unchanged (no trimming); booleans become
  "true"/"false"; numbers become json.dumps(value) of the decoded value (5 -> "5", 0.1 -> "0.1"); a date or datetime
  becomes value.isoformat(sep=" ") (date: isoformat()); a nested object or array becomes
  json.dumps(value, ensure_ascii=False); a Parquet column is cast to string with polars.
- A field that is absent from a record is null in that row. The columns of the table are the union of the field names
  over all its records (first-seen order); table["columns"] lists them.
Locators (1-based unless stated):
- CSV and Parquet: "row=N", N = data row number (header excluded), 1-based.
- Excel: "sheet=S;row=R", S = sheet title, R = Excel row number (header is row 1, first data row is 2). Rows that are
  completely empty are skipped but row numbers are never renumbered. A blank header cell is named "column_<position>".
- JSON: the document is an object whose arrays hold the records; table["structure"] lists the array paths with the key
  sets seen. The table is named after the last array of a path (path 'a[].b[]' -> table 'b', path 'c[]' -> table 'c'). For items of an
  array nested inside a first-level array: "batch=B;item=I" (B = 0-based index in the first-level array, I = 0-based
  index in the nested array). For items of a first-level array that holds records directly: "event=E" (0-based). A
  nested item carries, before its own fields, every non-array field of its enclosing first-level object (parent fields
  first, then the item's own fields; the nested array field itself is not a column). Do not call any helper from the
  platform; flatten the JSON yourself with the json module.
Allowed imports only: {", ".join(ALLOWED_IMPORTS)}. No network, no subprocess, no os/sys, no eval/exec/compile, no
dunder tricks. Never open, create or write any path other than source_path. Do not hard-code file names or data values.
"""
