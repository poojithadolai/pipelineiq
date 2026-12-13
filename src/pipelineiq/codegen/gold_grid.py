"""Platform calendar and grid for Gold (deterministic, no LLM): the reference the Gold gates and reconciliation use.

Implements only the parts of the Gold contract that define WHERE data is expected (period, slots, population windows,
present slots). Pricing and gap reasons are checked by the generated tests, with the gates checking their invariants.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time, timedelta
from typing import Any
from zoneinfo import ZoneInfo


def local_midnight(day: date, tz: ZoneInfo) -> datetime:
    return datetime.combine(day, time(0), tzinfo=tz).astimezone(UTC)


def as_instant(value: Any, tz: ZoneInfo) -> datetime | None:
    """A window bound or timestamp as a UTC instant; a date is local midnight of that date."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return (value if value.tzinfo else value.replace(tzinfo=UTC)).astimezone(UTC)
    if isinstance(value, date):
        return local_midnight(value, tz)
    raise TypeError(f"not a date or timestamp: {value!r}")


def day_of(instant: datetime, tz: ZoneInfo) -> date:
    return instant.astimezone(tz).date()


def day_slots(day: date, tz: ZoneInfo, step_minutes: int) -> list[datetime]:
    start, end = local_midnight(day, tz), local_midnight(day + timedelta(days=1), tz)
    step = timedelta(minutes=step_minutes)
    out, t = [], start
    while t < end:
        out.append(t)
        t += step
    return out


@dataclass
class Grid:
    """Expected and present slots per key over the period."""

    tz: ZoneInfo
    step_minutes: int
    days: list[date]
    expected: dict[Any, list[datetime]] = field(default_factory=dict)  # key -> sorted slots
    values: dict[Any, dict[datetime, float]] = field(default_factory=dict)  # key -> present slot -> summed value
    outside: list[dict[str, Any]] = field(default_factory=list)  # measure rows on no expected slot

    def slots_per_day(self, day: date) -> int:
        return len(day_slots(day, self.tz, self.step_minutes))

    def by_day(self, key: Any) -> dict[date, list[datetime]]:
        out: dict[date, list[datetime]] = {}
        for slot in self.expected.get(key, []):
            out.setdefault(day_of(slot, self.tz), []).append(slot)
        return out

    def missing(self, key: Any) -> list[datetime]:
        present = self.values.get(key, {})
        return [s for s in self.expected.get(key, []) if s not in present]


def build_grid(plan: Mapping[str, Any], measure_rows: Iterable[Mapping[str, Any]],
               population_rows: Iterable[Mapping[str, Any]]) -> Grid:
    tz = ZoneInfo(plan["calendar"]["timezone"])
    step = int(plan["calendar"]["interval_minutes"])
    m, p = plan["measure"], plan["population"]
    measure_rows = [r for r in measure_rows if r.get(m["key"]) is not None and r.get(m["timestamp"]) is not None]
    if not measure_rows:
        return Grid(tz, step, [])
    instants = [as_instant(r[m["timestamp"]], tz) for r in measure_rows]
    first, last = day_of(min(instants), tz), day_of(max(instants), tz)  # type: ignore[type-var]
    days = [first + timedelta(days=i) for i in range((last - first).days + 1)]
    all_slots = [s for d in days for s in day_slots(d, tz, step)]
    windows: dict[Any, list[tuple[datetime | None, datetime | None]]] = {}
    for row in population_rows:
        if row.get(p["key"]) is None:
            continue
        start = as_instant(row.get(p["start"]), tz) if p.get("start") else None
        end = as_instant(row.get(p["end"]), tz) if p.get("end") else None
        windows.setdefault(row[p["key"]], []).append((start, end))
    grid = Grid(tz, step, days)
    for key in sorted(windows):
        grid.expected[key] = [s for s in all_slots
                              if any((a is None or a <= s) and (b is None or s < b) for a, b in windows[key])]
    expected_sets = {k: set(v) for k, v in grid.expected.items()}
    for row, instant in zip(measure_rows, instants, strict=True):
        key = row[m["key"]]
        if instant in expected_sets.get(key, ()):
            slot_values = grid.values.setdefault(key, {})
            slot_values[instant] = slot_values.get(instant, 0.0) + float(row.get(m["value"]) or 0.0)
        else:
            grid.outside.append(dict(row))
    return grid
