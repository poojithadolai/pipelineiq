"""The Silver contract: the exact behaviour every generated Silver transform must have (shared by all Silver agents).

Pack-independent static text. The pack-specific facts (fields, sources, rules, reason codes) arrive in the per-entity
plan (``silver_plan.py``), which is built by code from the approved spec and the rule pack.
"""

from __future__ import annotations

from pipelineiq.rulepack import FLAG_SEMANTICS
from pipelineiq.spec import ORDER_OF_OPERATIONS

SILVER_CONTRACT_VERSION = "1"
SILVER_ENTRYPOINT = "transform_silver"
SILVER_ENTRY_SIGNATURE = "def transform_silver(inputs: dict, refs: dict, plan: dict, ctx: dict) -> dict"
SILVER_ALLOWED_IMPORTS = (
    "polars", "pyarrow", "json", "re", "datetime", "hashlib", "typing", "math", "itertools", "collections", "decimal",
)
SILVER_TEST_EXTRA_IMPORTS = ("pytest",)

SILVER_COLUMN = "record_ref"
INPUT_SEQ = "_seq"
MASKED_PREFIX = "_masked__"

RULE_SEMANTICS: dict[str, str] = {
    "not_null": "fires when the canonical value of `field` is null (an empty or whitespace-only text is null; a value "
                "that could not be cast or parsed is null).",
    "valid_timestamp": "fires when the canonical value of `field` is null (missing or unparseable, as not_null) OR lies "
                       "strictly after the record's load time: the Bronze lineage column `load_ts` of the same input "
                       "row, text '%Y-%m-%d %H:%M:%S' in UTC (a value cannot be observed after it was received). A date "
                       "compares as midnight UTC of that date.",
    "range": "fires when the canonical value of `field` is not null and is below `min` or above `max` (both bounds are "
             "inclusive: a value equal to a bound is valid). A null value never fires a range rule. The rule sees the "
             "value AFTER trimming, casting, unit conversion and timestamp handling.",
    "allowed_values": "fires when the canonical value of `field` is not null and is not exactly one of `values`.",
    "duplicate": "records are grouped by the canonical values of the `key` fields over ALL records of the entity "
                 "(all sources together, in plan source order then Bronze row order = `_seq` order); records with a "
                 "null key part belong to no group. Two records are identical when every canonical entity field "
                 "(not lineage, not flags) is equal. policy keep_first: in a group, the first record (lowest `_seq`) "
                 "is kept and every LATER record identical to the first fires; policy quarantine_all_on_conflict: "
                 "when a group holds records that are not all identical, EVERY record of the group fires. Other "
                 "rules do not influence grouping: a record that fires another rule still counts in its group.",
    "reference": "fires when the canonical value of `field` is null OR is not present in `ref_field` of the "
                 "validated (Silver) rows of `ref_entity`, passed in `refs[ref_entity]`. A null never matches.",
    "validity_window": "the record is matched to the `refs[ref_entity]` rows whose `ref_join_field` equals the record's "
                       "`join_field`; it fires when at least one such row exists and the record's `field` value lies "
                       "inside none of their windows [ref_start_field, ref_end_field): the start is INCLUSIVE, the end "
                       "is EXCLUSIVE, a null start or null end is open on that side. It does not fire when the "
                       "`field` or `join_field` is null or when no reference row matches (the reference rule covers "
                       "that case). A date compares as midnight UTC of that date.",
    "monotonic_non_decreasing": "records are partitioned by the canonical values of `partition_by` and ordered by "
                                "`order_by` then `_seq`; a record fires when its `field` value is lower than the "
                                "`field` value of the immediately preceding record of its partition (records "
                                "that fire other rules still count as predecessors). Records with a null `field`, "
                                "`order_by` or partition value are skipped: they neither fire nor act as predecessor.",
}

FLAG_TEXT = "\n".join(f"- {condition.value}: {text}" for condition, text in FLAG_SEMANTICS.items())

SILVER_CONTRACT = f"""\
# Silver contract (version {SILVER_CONTRACT_VERSION})
Silver turns the Bronze rows of ONE logical entity into typed, canonical, validated records (`silver`) and records
that failed a rule (`quarantine`). Every Bronze record ends up in exactly one of the two. Nothing is dropped.

Entry point (exact signature, module level):
    {SILVER_ENTRY_SIGNATURE}
- inputs: {{table_id: pyarrow.Table}} for every source table of the entity, in plan source order. Each table holds the
  Bronze columns (record_ref, source_file, locator, load_ts, run_id and the raw fields, all pyarrow string; personal
  data is already masked by the platform) plus `_seq` (int64: 0-based position of the record over all sources of the
  entity, source order then row order) and, where the plan says so, boolean `_masked__<REASON_CODE>` columns.
- refs: {{entity_name: pyarrow.Table}} validated Silver rows of the entities this entity's rules reference (same
  columns as that entity's silver output).
- plan: the per-entity plan dict that you see in the goal (JSON-compatible). Read behaviour from it; never hard-code
  column names, entity names, rule ids, reason codes, units, formats or numbers: they must come from `plan`.
- ctx: {{"run_id": str}}.
Return {{"silver": pyarrow.Table, "quarantine": pyarrow.Table}}.

## Order of operations (per record)
{ORDER_OF_OPERATIONS}. Rules are evaluated on the canonical values that result from steps 1-4.
1. rename / schema map: the canonical field is read from the source column named in `read_from[0]`; when that value
   is null the next column of `read_from` (an alternate, drifted name) is used. Fields in `absent_fields` are null.
2. trim and cast: an empty or whitespace-only text becomes null for every field. A field of type number, integer or
   boolean is always trimmed and cast (number -> float64 via decimal text; integer -> int64; boolean -> true/false
   words, case-insensitive; text that cannot be cast becomes null, it is never an error). A string field is trimmed
   only when its `trim` is true, otherwise kept as it is.
3. unit conversion: when `unit_convert` is set and the record's unit column (trimmed, compared case-insensitively)
   equals `from_unit`, the value becomes raw_value * factor (exactly that product). Any other unit value (target unit,
   blank or unknown) leaves the value unconverted.
4. timestamp parse and shift: parse the trimmed text with Python `datetime.strptime`, trying the pairs
   `[python_format, plan_format]` of the field's `parse.strptime` in order (first that matches wins; truncate a
   fraction longer than 6 digits to 6 first). Use these Python formats as given: never translate `parse.formats`
   yourself (they are polars/chrono patterns, kept for reference; `plan_format` says which one matched, which the
   default-format flag needs). Without formats use ISO-8601 (`datetime.fromisoformat`). A timestamp is stored in UTC:
   a text with an offset is converted, a text without one is taken as UTC. `shift_minutes` is added to the parsed
   timestamp. A `date` field takes the date part (no shift) and is stored as a date32. A null or blank text gives a
   null value; text that does not parse also gives a null value. Neither sends the record to quarantine by itself:
   only a rule that fires does (for example not_null).
5. rules: evaluate every rule of the plan on the canonical values (semantics below). A record that fires no rule goes
   to silver, otherwise to quarantine.

## Output columns (exact names, order and types: `plan["output"]`)
silver: record_ref (string), source_table (string, the table_id), one column per entity field in plan order with the
Arrow type given in plan["output"]["silver"] (a list type is written `list<string>`), then `flags` (list<string>: the distinct FLAG reason codes that apply to
the record, sorted alphabetically). quarantine: record_ref, source_table, reason_code (string: the primary reason),
rule_ids (list<string>: every rule that fired, in plan rule order), raw_values (string: JSON object
{{input column: value}} of the record's raw input fields in input column order, excluding the Bronze lineage
columns, `_seq` and `_masked__*`; null stays null; json.dumps with ensure_ascii=False).
Row order: silver and quarantine each in `_seq` order. The same input must always give identical output.

## Reason codes
Each quarantined record carries ONE primary reason_code: the code, among the reason codes of the rules that fired,
that comes first in `plan["precedence"]` (highest precedence first); `rule_ids` lists all fired rules. A FLAG reason
code never quarantines; it is attached in `flags` of silver records when its condition holds for that record:
{FLAG_TEXT}
`plan["sources"][i]["flags"]` lists, per source, the flag codes that apply with the columns they depend on. A flag
that is not listed for a source never applies to its records. A SOURCE_NAME_MAPPED-like flag concerns the columns in
the flag's `columns`; a masking flag reads the boolean `_masked__<CODE>` column of the input.

## Rule semantics
{chr(10).join(f"- {name}: {text}" for name, text in RULE_SEMANTICS.items())}

Allowed imports only: {", ".join(SILVER_ALLOWED_IMPORTS)}. No file or network access at all (no open, no Path, no
read_* or write_* calls), no subprocess, no os/sys, no eval/exec/compile. The data arrives in the arguments; the runtime
writes the output. Do not hard-code file names, column names or data values.
"""
