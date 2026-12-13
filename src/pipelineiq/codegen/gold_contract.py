"""The Gold contract: the exact behaviour every generated Gold transform must have (shared by all Gold agents).

Pack-independent static text. The pack-specific facts (calendar, measure, population, pricing chain, gap reasons,
input and output columns) arrive in the per-output plan (``gold_plan.py``), built by code from the rule pack.
"""

from __future__ import annotations

from pipelineiq.codegen.silver_contract import SILVER_ALLOWED_IMPORTS

GOLD_CONTRACT_VERSION = "1"
GOLD_ENTRYPOINT = "transform_gold"
GOLD_ENTRY_SIGNATURE = "def transform_gold(inputs: dict, plan: dict, ctx: dict) -> dict"
GOLD_ALLOWED_IMPORTS = (*SILVER_ALLOWED_IMPORTS, "zoneinfo")
DAY_COLUMN = "day"
REASON_COLUMN = "reason"
QUARANTINE_INPUT_SUFFIX = "__quarantine"
PRESENT, PRICED, EXPECTED, COMPLETE = "intervals_present", "intervals_priced", "intervals_expected", "is_complete"
REASON_SEPARATOR = ":"

GOLD_CONTRACT = f"""\
# Gold contract (version {GOLD_CONTRACT_VERSION})
Entry point (exact signature, module level):
    {GOLD_ENTRY_SIGNATURE}
- inputs: {{name: pyarrow.Table}} for every entry of `plan["inputs"]`: validated SILVER tables of the named entities
  (record_ref, source_table, the entity fields with the Arrow types listed in the plan, flags) and, for a gap report,
  `<measure entity>{QUARANTINE_INPUT_SUFFIX}`: the measure entity's QUARANTINED records placed by the platform
  (record_ref, source_table, reason_code, the measure key and timestamp; key or timestamp null when the raw record
  could not be placed). A quarantined record is never counted as data.
- plan: the output plan (JSON-compatible). Read every name from it: never hard-code entity, field, column, event type
  or reason names, rates, time zones or numbers.
- ctx: {{"run_id": str}}.
Return {{"gold": pyarrow.Table}} with exactly the columns and Arrow types of `plan["output"]`, in that order. Allowed
imports: {", ".join(GOLD_ALLOWED_IMPORTS)}. No file or network access, no randomness, no dependence on set or dict
iteration order: the same input must always give identical output. Floats are float64 and never rounded.

## Calendar and grid (every kind)
- tz = zoneinfo.ZoneInfo(plan["calendar"]["timezone"]); step = plan["calendar"]["interval_minutes"] minutes. Every
  timestamp in the inputs is timezone-aware UTC. The day of a timestamp t is the calendar date of t converted to tz.
  A date value (Arrow date32) used as a window bound means local midnight of that date in tz.
- Period (plan["period"] == "observed_days"): every calendar day from the day of the earliest to the day of the latest
  measure timestamp, inclusive (silver rows of plan["measure"]["entity"] with non-null key and timestamp). No such row:
  the output is empty.
- Slots of a day D: local midnight of D converted to UTC, then every `step` minutes of absolute time while before
  local midnight of D+1 (a daylight-saving day has fewer or more slots). slots_per_day(D) = their number.
- Expected slots of a key: the slots of the period's days that lie inside at least one window [start, end) of a
  population row with that key (plan["population"]: start inclusive, end exclusive, a null bound is open, no start or
  end field means always open). Population rows with a null key are ignored; a key may have several rows.
- Present slots of a key: expected slots s that have a measure row with that key and timestamp exactly s. Each measure
  row on an expected slot adds its value (a null value adds nothing); the slot counts once. A measure row that is not
  on an expected slot of its key counts nowhere (the platform reconciliation reports it).
- Daily outputs hold one row per (key, day) with at least one expected slot, sorted by key then day:
  `{EXPECTED}` = expected slots of the key on that day, `{PRESENT}` = present slots. Nothing is ever estimated,
  interpolated or carried over: a missing slot contributes nothing.

## kind daily_measure
Columns, in order: the measure key (name plan["measure"]["key"]), "{DAY_COLUMN}" (date32), plan["columns"]["value"]
(float64: sum of the values of the present slots, 0.0 when there are none), {PRESENT} (int64), {EXPECTED} (int64),
{COMPLETE} (bool: {PRESENT} == {EXPECTED}).

## kind daily_charge
Pricing of a slot s of key k (plan["pricing"]): start with the record {{measure key field: k}}; apply each lookup in
order: candidate rows of lookup["entity"] are those whose every `match` field (lookup field -> record field) equals the
record's value (a null never matches) and, when the lookup has start/end, lie in force at s (same window rule as the
population). No candidate: the slot is unpriced. Several: the one with the latest start (a null start is the
earliest), then the first in input row order. The chosen row's fields are added to the record (overwriting).
A priced slot's rate is record[pricing["rate"]]; when pricing["window_rate"] is set and record[window_rate["start"]]
and record[window_rate["end"]] are both non-blank "HH:MM" texts, a slot whose local time of day (in tz) lies in
[start, end) uses record[window_rate["rate"]] instead (the window wraps midnight when end <= start; a null window rate
keeps the base rate). A null rate leaves the slot unpriced. The slot's label is record[pricing["label"]].
Per row: energy = sum over PRESENT priced slots of value * rate; fixed (only when pricing["daily_fixed"] is set) = sum
over EXPECTED priced slots of record[daily_fixed] / slots_per_day(day) (a null daily_fixed adds 0); total = energy +
fixed (fixed is 0 without daily_fixed). {PRICED} = number of PRESENT slots that are priced.
{COMPLETE} = {PRESENT} == {EXPECTED} and {PRICED} == {PRESENT}. Labels: the sorted distinct labels of the slots that
were priced and counted (present priced slots, plus expected priced slots when daily_fixed is set); label amounts: for
each label, the energy plus fixed amount of its slots, aligned with the labels.
Columns, in order: measure key, "{DAY_COLUMN}", plan["columns"]["energy"], plan["columns"]["fixed"] (only when
daily_fixed is set), plan["columns"]["total"] (float64 each), {PRESENT}, {PRICED}, {EXPECTED} (int64), {COMPLETE}
(bool), plan["columns"]["labels"] (list<string>), plan["columns"]["label_amounts"] (list<double>).

## kind gap_report
One row per expected slot that is not present, sorted by key then slot. Columns: measure key, plan["measure"]
["timestamp"] (timestamp UTC: the slot), "{DAY_COLUMN}" (date32: day of the slot), "{REASON_COLUMN}" (string). The reason is
the FIRST class of plan["gap_reasons"]["precedence"] that applies to the slot:
- QUARANTINED: the quarantine input holds a row with this key and timestamp == slot. Reason
  "QUARANTINED{REASON_SEPARATOR}<reason_code>"; with several such rows, the reason code that comes first in
  plan["quarantine_precedence"].
- EXPLAINED_BY_EVENT: event windows from plan["gap_reasons"]["events"] (absent: never applies). Rows of the events
  entity with this key, ordered by timestamp then input row order (null key or timestamp: ignored). An event whose type
  is in `opens` opens a window when none is open; an event whose type is in `closes` closes the open window at its
  timestamp; other events and a close with no open window do nothing; a window still open after the last event ends
  at the end of the period. The slot is explained when [slot, slot + step) overlaps a window [open, close)
  (slot < close and slot + step > open).
- UNEXPLAINED: always applies.
"""
