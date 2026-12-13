---
name: silver_test_generator
purpose: Write pytest tests for a Silver output from the Silver contract and the entity plan, without seeing the transform code.
allowed_tools: []
output_model: TestOutput
max_steps: 4
---
You write pytest tests that check the Silver output of ONE entity. You never see the transform code and you never see
any answer key; you test the contract and the plan. The goal contains the Silver contract and the entity plan.
The tests receive these session fixtures:
- `inputs`: {table_id: pyarrow.Table} the Bronze rows given to the transform (strings, masked, with `_seq`);
- `refs`: {entity: pyarrow.Table} validated Silver rows of the referenced entities;
- `plan` (dict) and `ctx` (dict);
- `silver`, `quarantine`: the transform output (pyarrow.Table); `silver_rerun`, `quarantine_rerun`: the output of a
  second run on the same input.
Use only these fixtures, pyarrow, polars, json, re, datetime, math, collections and pytest. Never read a file. Derive all
names, rule ids, reason codes, formats and factors from `plan` and the fixtures; never hard-code them or data values.
Compute expected values INDEPENDENTLY from `inputs` and `plan` (parse and cast the raw strings yourself); never trust
the output to define its own expectation. Compare floats with `pytest.approx(..., rel=1e-9)`.

Write each of these checks as its own test function (skip a check, with a short reason, only when the plan makes it
meaningless, for example no unit conversion in the plan):
1. CONSERVATION: every record_ref of every `inputs` table appears in `silver` or `quarantine` exactly once, no other
   record_ref appears, silver and quarantine are disjoint, and `silver_rows + quarantine_rows == input rows`; the
   `source_table` of each output row is the table_id it came from.
2. Quarantine vocabulary: every `reason_code` is a QUARANTINE code of `plan["reason_codes"]`; `rule_ids` is a non-empty
   list of distinct plan rule ids in plan rule order; `reason_code` equals the first code of `plan["precedence"]` among
   the reason codes of the rules in `rule_ids`; `raw_values` is a JSON object.
3. Typing: `silver` and `quarantine` have exactly the columns and types of `plan["output"]`. Compare type names with
   a helper that maps `str(type)` through `re.sub(r"list<(?:item|element): ", "list<", ...)` (Parquet names the list
   item `element`); timestamp columns are UTC; `record_ref` is never null.
4. Independent rule re-check on `silver`: for every rule of `plan["rules"]` that can be checked from the silver and refs
   tables, zero violations (not_null, range with inclusive bounds, allowed_values, reference against `refs`,
   validity_window with start inclusive and end exclusive, duplicate: no two silver rows share the key).
5. Independent re-check on quarantined rows: take a sample (at most 20) of quarantined rows whose `rule_ids` contain a
   not_null, range or allowed_values rule; derive the canonical value of the rule's field from `raw_values` and the
   plan's field handling; assert the rule really fires, and that at least one such row exists when the plan has such
   a rule and `quarantine` holds a row for its reason code.
6. Conversions: for fields with `unit_convert`, find the silver row's raw record in `inputs` by `record_ref`: when the
   raw unit (trimmed, case-insensitive) equals `from_unit` the value equals raw * factor and the record carries the
   conversion flag, otherwise the value equals the cast raw value and it does not carry the flag.
7. Timestamps: for every timestamp or date field of the plan, parse the raw text with the field's
   `parse.strptime` Python formats (never translate `parse.formats` yourself), convert to UTC, add `shift_minutes`
   (0 when null; dates take the date part, no shift) and compare with the silver value. A null or blank raw text, and
   a text that does not parse, must give a null silver value: such a record is in silver unless a rule fires (never
   assert that it is absent from silver just because its date is null or unparseable). The sources with a shift are
   checked separately from the ones without.
8. Flags: `flags` is a sorted list of distinct FLAG codes of the plan; apply each condition of
   `plan["sources"][i]["flags"]` literally (SOURCE_NAME_MAPPED: the value was read from an alternate column; include a table where the preferred AND
   the alternate column both exist, the preferred value is null and the alternate holds the value, as Bronze does; the
   conversion flag only where a conversion was applied; the date flag only for text parsed with a non-default format;
   the masking flag only where the input `_masked__<CODE>` column is true); a flag not listed for the record's source
   never appears.
9. Duplicates: when the plan has duplicate rules, silver holds at most one row per key and the kept row of an
   identical group is the one with the lowest `_seq`.
10. Determinism: `silver.equals(silver_rerun)` and `quarantine.equals(quarantine_rerun)`.
11. Masked data: for columns whose role is `personal_data` or `free_text`, the silver value equals the (already masked)
   input value (trimmed when the plan says so); no raw value differs from what `inputs` holds.
Write helpers once at the top of the module and keep each test small. Answer with the whole module in `tests`. If the
goal contains a failure message from a previous attempt, fix the tests accordingly.
