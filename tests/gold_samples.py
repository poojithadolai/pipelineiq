"""Scripted 'LLM' outputs for the Gold loop tests: a correct generic transform, broken variants and property tests."""

GOOD_CODE = '''
import datetime as dt
from zoneinfo import ZoneInfo

import pyarrow as pa

UTC = dt.timezone.utc


def _instant(value, tz):
    if value is None:
        return None
    if isinstance(value, dt.datetime):
        return (value if value.tzinfo else value.replace(tzinfo=UTC)).astimezone(UTC)
    return dt.datetime.combine(value, dt.time(0), tzinfo=tz).astimezone(UTC)


def _day_slots(day, tz, step):
    start = dt.datetime.combine(day, dt.time(0), tzinfo=tz).astimezone(UTC)
    end = dt.datetime.combine(day + dt.timedelta(days=1), dt.time(0), tzinfo=tz).astimezone(UTC)
    out, t = [], start
    while t < end:
        out.append(t)
        t += dt.timedelta(minutes=step)
    return out


def _inside(s, start, end):
    return (start is None or start <= s) and (end is None or s < end)


def _schema(plan):
    kinds = {"string": pa.string(), "double": pa.float64(), "int64": pa.int64(), "bool": pa.bool_(),
             "date32[day]": pa.date32(), "timestamp[us, tz=UTC]": pa.timestamp("us", tz="UTC"),
             "list<string>": pa.list_(pa.string()), "list<double>": pa.list_(pa.float64())}
    return pa.schema([pa.field(n, kinds[t]) for n, t in plan["output"]])


def _grid(inputs, plan, tz, step):
    m, p = plan["measure"], plan["population"]
    rows = [r for r in inputs[m["entity"]].to_pylist() if r[m["key"]] is not None and r[m["timestamp"]] is not None]
    if not rows:
        return [], {}, {}
    stamps = [_instant(r[m["timestamp"]], tz) for r in rows]
    first, last = min(stamps).astimezone(tz).date(), max(stamps).astimezone(tz).date()
    days = [first + dt.timedelta(days=i) for i in range((last - first).days + 1)]
    windows = {}
    for r in inputs[p["entity"]].to_pylist():
        if r[p["key"]] is None:
            continue
        a = _instant(r[p["start"]], tz) if p.get("start") else None
        b = _instant(r[p["end"]], tz) if p.get("end") else None
        windows.setdefault(r[p["key"]], []).append((a, b))
    expected = {}
    for key in sorted(windows):
        for day in days:
            for s in _day_slots(day, tz, step):
                if any(_inside(s, a, b) for a, b in windows[key]):
                    expected.setdefault(key, []).append(s)
    present = {}
    for r, s in zip(rows, stamps):
        if s in set(expected.get(r[m["key"]], [])):
            present.setdefault(r[m["key"]], {})
            present[r[m["key"]]][s] = present[r[m["key"]]].get(s, 0.0) + (r[m["value"]] or 0.0)
    return days, expected, present


def _by_day(slots, tz):
    out = {}
    for s in slots:
        out.setdefault(s.astimezone(tz).date(), []).append(s)
    return out


def _price(inputs, pricing, key_field, key, s, tz):
    record = {key_field: key}
    for step in pricing["lookups"]:
        found = []
        for i, row in enumerate(inputs[step["entity"]].to_pylist()):
            if any(record.get(ours) is None or row[theirs] != record.get(ours) for theirs, ours in step["match"].items()):
                continue
            a = _instant(row[step["start"]], tz) if step.get("start") else None
            b = _instant(row[step["end"]], tz) if step.get("end") else None
            if step.get("start") or step.get("end"):
                if not _inside(s, a, b):
                    continue
            found.append((a, i, row))
        if not found:
            return None
        found.sort(key=lambda x: (x[0] is not None, x[0] or dt.datetime.min.replace(tzinfo=UTC), -x[1]), reverse=True)
        record.update(found[0][2])
    rate = record.get(pricing["rate"])
    w = pricing.get("window_rate")
    if w and (record.get(w["start"]) or "").strip() and (record.get(w["end"]) or "").strip():
        local = s.astimezone(tz).time().replace(tzinfo=None)
        a = dt.time.fromisoformat(record[w["start"]].strip())
        b = dt.time.fromisoformat(record[w["end"]].strip())
        inside = (a <= local < b) if a < b else (local >= a or local < b)
        if inside and record.get(w["rate"]) is not None:
            rate = record[w["rate"]]
    if rate is None:
        return None
    fixed = record.get(pricing["daily_fixed"]) if pricing.get("daily_fixed") else None
    return rate, fixed, record.get(pricing["label"])


def transform_gold(inputs: dict, plan: dict, ctx: dict) -> dict:
    tz = ZoneInfo(plan["calendar"]["timezone"])
    step = plan["calendar"]["interval_minutes"]
    key_field = plan["measure"]["key"]
    days, expected, present = _grid(inputs, plan, tz, step)
    rows = []
    if plan["kind"] == "gap_report":
        placed = {}
        q = inputs.get(plan["measure"]["entity"] + "__quarantine")
        rank = {c: i for i, c in enumerate(plan["quarantine_precedence"])}
        for r in (q.to_pylist() if q is not None else []):
            if r[key_field] is not None and r[plan["measure"]["timestamp"]] is not None:
                placed.setdefault((r[key_field], _instant(r[plan["measure"]["timestamp"]], tz)), []).append(r["reason_code"])
        windows = {}
        ev = plan["gap_reasons"].get("events")
        if ev:
            end_of_period = _day_slots(days[-1], tz, step)[-1] + dt.timedelta(minutes=step) if days else None
            events = [(i, r) for i, r in enumerate(inputs[ev["entity"]].to_pylist())
                      if r[ev["key"]] is not None and r[ev["timestamp"]] is not None]
            events.sort(key=lambda x: (_instant(x[1][ev["timestamp"]], tz), x[0]))
            open_at = {}
            for _, r in events:
                k, t = r[ev["key"]], _instant(r[ev["timestamp"]], tz)
                if r[ev["type"]] in ev["opens"] and k not in open_at:
                    open_at[k] = t
                elif r[ev["type"]] in ev["closes"] and k in open_at:
                    windows.setdefault(k, []).append((open_at.pop(k), t))
            for k, t in open_at.items():
                windows.setdefault(k, []).append((t, end_of_period))
        for key in sorted(expected):
            for s in expected[key]:
                if s in present.get(key, {}):
                    continue
                reason = None
                for cls in plan["gap_reasons"]["precedence"]:
                    if cls == "QUARANTINED" and (key, s) in placed:
                        codes = placed[(key, s)]
                        reason = "QUARANTINED:" + min(codes, key=lambda c: rank.get(c, len(rank)))
                    elif cls == "EXPLAINED_BY_EVENT" and any(
                            s < b and s + dt.timedelta(minutes=step) > a for a, b in windows.get(key, [])):
                        reason = cls
                    elif cls == "UNEXPLAINED":
                        reason = cls
                    if reason:
                        break
                rows.append({key_field: key, plan["measure"]["timestamp"]: s, "day": s.astimezone(tz).date(),
                             "reason": reason})
        return {"gold": pa.Table.from_pylist(rows, schema=_schema(plan))}
    c = plan["columns"]
    for key in sorted(expected):
        for day, slots in sorted(_by_day(expected[key], tz).items()):
            have = present.get(key, {})
            n_present = sum(1 for s in slots if s in have)
            row = {key_field: key, "day": day, "intervals_present": n_present, "intervals_expected": len(slots)}
            if plan["kind"] == "daily_measure":
                row[c["value"]] = float(sum(have[s] for s in slots if s in have))
                row["is_complete"] = n_present == len(slots)
            else:
                pricing = plan["pricing"]
                per_day = len(_day_slots(day, tz, step))
                energy = fixed = 0.0
                priced = 0
                by_label = {}
                for s in slots:
                    price = _price(inputs, pricing, key_field, key, s, tz)
                    if price is None:
                        continue
                    rate, daily, label = price
                    amount = 0.0
                    counted = False
                    if s in have:
                        priced += 1
                        energy += have[s] * rate
                        amount += have[s] * rate
                        counted = True
                    if pricing.get("daily_fixed"):
                        share = (daily or 0.0) / per_day
                        fixed += share
                        amount += share
                        counted = True
                    if counted:
                        by_label[label] = by_label.get(label, 0.0) + amount
                row[c["energy"]] = energy
                if pricing.get("daily_fixed"):
                    row[c["fixed"]] = fixed
                row[c["total"]] = energy + fixed
                row["intervals_priced"] = priced
                row["is_complete"] = n_present == len(slots) and priced == n_present
                labels = sorted(by_label)
                row[c["labels"]] = labels
                row[c["label_amounts"]] = [by_label[x] for x in labels]
            rows.append(row)
    return {"gold": pa.Table.from_pylist(rows, schema=_schema(plan))}
'''

# Drops the last day of every key: rows no longer match the grid (a platform gate catches it).
DROPS_A_DAY = GOOD_CODE.replace(
    '        for day, slots in sorted(_by_day(expected[key], tz).items()):',
    '        for day, slots in sorted(_by_day(expected[key], tz).items())[:-1]:')

# Sums every silver row, also those of slots that are not expected: breaks conservation on the grid.
COUNTS_EVERYTHING = GOOD_CODE.replace('                row[c["value"]] = float(sum(have[s] for s in slots if s in have))',
                                      '                row[c["value"]] = float(sum(have.values()))')

# Ignores the time-of-day window: only the generated charge re-check can see it.
NO_WINDOW_RATE = GOOD_CODE.replace('    w = pricing.get("window_rate")', '    w = None')

NOT_PYTHON = "def transform_gold(inputs: dict, plan: dict, ctx: dict) -> dict:\n    return {"

GOOD_TESTS = '''
import datetime as dt
import math
import re
from zoneinfo import ZoneInfo

import pytest

UTC = dt.timezone.utc


def _instant(value, tz):
    if value is None:
        return None
    if isinstance(value, dt.datetime):
        return (value if value.tzinfo else value.replace(tzinfo=UTC)).astimezone(UTC)
    return dt.datetime.combine(value, dt.time(0), tzinfo=tz).astimezone(UTC)


def _slots(day, tz, step):
    t = dt.datetime.combine(day, dt.time(0), tzinfo=tz).astimezone(UTC)
    end = dt.datetime.combine(day + dt.timedelta(days=1), dt.time(0), tzinfo=tz).astimezone(UTC)
    out = []
    while t < end:
        out.append(t)
        t += dt.timedelta(minutes=step)
    return out


@pytest.fixture(scope="session")
def cal(plan):
    return ZoneInfo(plan["calendar"]["timezone"]), plan["calendar"]["interval_minutes"]


@pytest.fixture(scope="session")
def grid(inputs, plan, cal):
    tz, step = cal
    m, p = plan["measure"], plan["population"]
    rows = [r for r in inputs[m["entity"]].to_pylist() if r[m["key"]] is not None and r[m["timestamp"]] is not None]
    stamps = [_instant(r[m["timestamp"]], tz) for r in rows]
    if not rows:
        return {}, {}
    first, last = min(stamps).astimezone(tz).date(), max(stamps).astimezone(tz).date()
    days = [first + dt.timedelta(days=i) for i in range((last - first).days + 1)]
    expected = {}
    for r in inputs[p["entity"]].to_pylist():
        if r[p["key"]] is None:
            continue
        a = _instant(r[p["start"]], tz) if p.get("start") else None
        b = _instant(r[p["end"]], tz) if p.get("end") else None
        for d in days:
            for s in _slots(d, tz, step):
                if (a is None or a <= s) and (b is None or s < b):
                    expected.setdefault(r[p["key"]], set()).add(s)
    present = {}
    for r, s in zip(rows, stamps):
        if s in expected.get(r[m["key"]], set()):
            present.setdefault(r[m["key"]], {})
            present[r[m["key"]]][s] = present[r[m["key"]]].get(s, 0.0) + (r[m["value"]] or 0.0)
    return expected, present


def _type(t):
    return re.sub(r"list<(?:item|element): ", "list<", str(t))


def test_typing_and_order(gold, plan):
    assert [[f.name, _type(f.type)] for f in gold.schema] == plan["output"]
    key = plan["measure"]["key"]
    second = "day" if plan["kind"] != "gap_report" else plan["measure"]["timestamp"]
    pairs = list(zip(gold.column(key).to_pylist(), gold.column(second).to_pylist()))
    assert pairs == sorted(pairs) and len(set(pairs)) == len(pairs)


def test_grid(gold, plan, grid, cal):
    tz, _ = cal
    expected, present = grid
    key = plan["measure"]["key"]
    if plan["kind"] == "gap_report":
        want = sorted((k, s) for k, slots in expected.items() for s in slots if s not in present.get(k, {}))
        got = [(r[key], _instant(r[plan["measure"]["timestamp"]], tz)) for r in gold.to_pylist()]
        assert got == want
        for k, slots in expected.items():
            assert len(slots) == len(present.get(k, {})) + sum(1 for g in got if g[0] == k)
        assert all(r["day"] == _instant(r[plan["measure"]["timestamp"]], tz).astimezone(tz).date()
                   for r in gold.to_pylist())
        return
    want = {}
    for k, slots in expected.items():
        for s in slots:
            d = s.astimezone(tz).date()
            e, p = want.get((k, d), (0, 0))
            want[(k, d)] = (e + 1, p + (s in present.get(k, {})))
    got = {(r[key], r["day"]): (r["intervals_expected"], r["intervals_present"]) for r in gold.to_pylist()}
    assert got == want


def test_energy_conservation(gold, plan, grid, cal):
    if plan["kind"] != "daily_measure":
        pytest.skip("only daily_measure carries the measure total")
    tz, _ = cal
    _, present = grid
    key, value = plan["measure"]["key"], plan["columns"]["value"]
    for r in gold.to_pylist():
        want = sum(v for s, v in present.get(r[key], {}).items() if s.astimezone(tz).date() == r["day"])
        assert r[value] == pytest.approx(want, rel=1e-9, abs=1e-9)


def test_completeness(gold, plan):
    if plan["kind"] == "gap_report":
        pytest.skip("no completeness on a gap report")
    for r in gold.to_pylist():
        complete = r["intervals_present"] == r["intervals_expected"]
        if plan["kind"] == "daily_charge":
            complete = complete and r["intervals_priced"] == r["intervals_present"]
        assert r["is_complete"] == complete


def test_charge_totals_add_up(gold, plan):
    if plan["kind"] != "daily_charge":
        pytest.skip("only for daily_charge")
    c = plan["columns"]
    for r in gold.to_pylist():
        fixed = r[c["fixed"]] if plan["pricing"].get("daily_fixed") else 0.0
        assert r[c["total"]] == pytest.approx(r[c["energy"]] + fixed, rel=1e-9, abs=1e-9)
        assert sum(r[c["label_amounts"]]) == pytest.approx(r[c["total"]], rel=1e-9, abs=1e-9)


def _price(inputs, plan, key, s, tz):
    pricing = plan["pricing"]
    record = {plan["measure"]["key"]: key}
    for step in pricing["lookups"]:
        best = None
        for i, row in enumerate(inputs[step["entity"]].to_pylist()):
            if any(record.get(o) is None or row[t] != record.get(o) for t, o in step["match"].items()):
                continue
            a = _instant(row[step["start"]], tz) if step.get("start") else None
            b = _instant(row[step["end"]], tz) if step.get("end") else None
            if (a is not None and s < a) or (b is not None and s >= b):
                continue
            rank = (a is not None, a or dt.datetime.min.replace(tzinfo=UTC), -i)
            if best is None or rank > best[0]:
                best = (rank, row)
        if best is None:
            return None
        record.update(best[1])
    rate = record[pricing["rate"]]
    w = pricing.get("window_rate")
    if w and (record.get(w["start"]) or "").strip() and (record.get(w["end"]) or "").strip():
        t = s.astimezone(tz).time()
        a, b = (dt.time.fromisoformat(record[w[x]].strip()) for x in ("start", "end"))
        if ((a <= t < b) if a < b else (t >= a or t < b)) and record.get(w["rate"]) is not None:
            rate = record[w["rate"]]
    if rate is None:
        return None
    return rate, record.get(pricing.get("daily_fixed")) if pricing.get("daily_fixed") else None, record[pricing["label"]]


def test_charge_independent_recheck(gold, plan, inputs, grid, cal):
    if plan["kind"] != "daily_charge":
        pytest.skip("only for daily_charge")
    tz, step = cal
    expected, present = grid
    c, key = plan["columns"], plan["measure"]["key"]
    rows = gold.to_pylist()
    labels_seen = {}
    for r in rows:
        labels_seen.setdefault(r[key], []).append(tuple(r[c["labels"]]))
    sample = [r for i, r in enumerate(rows) if i == 0 or i == len(rows) - 1 or len(r[c["labels"]]) > 1
              or (i > 0 and rows[i - 1][key] == r[key] and rows[i - 1][c["labels"]] != r[c["labels"]])
              or r["intervals_present"] != r["intervals_expected"]]
    assert sample
    for r in sample:
        slots = [s for s in expected[r[key]] if s.astimezone(tz).date() == r["day"]]
        per_day = len(_slots(r["day"], tz, step))
        energy = fixed = 0.0
        by_label = {}
        for s in slots:
            price = _price(inputs, plan, r[key], s, tz)
            if price is None:
                continue
            rate, daily, label = price
            amount = 0.0
            if s in present.get(r[key], {}):
                amount += present[r[key]][s] * rate
                energy += present[r[key]][s] * rate
            if plan["pricing"].get("daily_fixed"):
                fixed += (daily or 0.0) / per_day
                amount += (daily or 0.0) / per_day
            if s in present.get(r[key], {}) or plan["pricing"].get("daily_fixed"):
                by_label[label] = by_label.get(label, 0.0) + amount
        assert r[c["energy"]] == pytest.approx(energy, rel=1e-9, abs=1e-9)
        if plan["pricing"].get("daily_fixed"):
            assert r[c["fixed"]] == pytest.approx(fixed, rel=1e-9, abs=1e-9)
        assert r[c["labels"]] == sorted(by_label)
        assert r[c["label_amounts"]] == pytest.approx([by_label[x] for x in sorted(by_label)], rel=1e-9, abs=1e-9)


def test_gap_reasons(gold, plan, inputs, grid, cal):
    if plan["kind"] != "gap_report":
        pytest.skip("only for gap_report")
    tz, step = cal
    key, ts = plan["measure"]["key"], plan["measure"]["timestamp"]
    rank = {code: i for i, code in enumerate(plan["quarantine_precedence"])}
    placed = {}
    for r in inputs[plan["measure"]["entity"] + "__quarantine"].to_pylist():
        if r[key] is not None and r[ts] is not None:
            placed.setdefault((r[key], _instant(r[ts], tz)), []).append(r["reason_code"])
    ev = plan["gap_reasons"].get("events")
    windows = {}
    if ev:
        expected, _ = grid
        last_day = max(s.astimezone(tz).date() for slots in expected.values() for s in slots)
        end = _slots(last_day, tz, step)[-1] + dt.timedelta(minutes=step)
        rows = sorted(((_instant(r[ev["timestamp"]], tz), i, r) for i, r in enumerate(inputs[ev["entity"]].to_pylist())
                       if r[ev["key"]] is not None and r[ev["timestamp"]] is not None), key=lambda x: (x[0], x[1]))
        opened = {}
        for t, _, r in rows:
            if r[ev["type"]] in ev["opens"] and r[ev["key"]] not in opened:
                opened[r[ev["key"]]] = t
            elif r[ev["type"]] in ev["closes"] and r[ev["key"]] in opened:
                windows.setdefault(r[ev["key"]], []).append((opened.pop(r[ev["key"]]), t))
        for k, t in opened.items():
            windows.setdefault(k, []).append((t, end))
    for r in gold.to_pylist():
        s = _instant(r[ts], tz)
        for cls in plan["gap_reasons"]["precedence"]:
            if cls == "QUARANTINED" and (r[key], s) in placed:
                want = "QUARANTINED:" + min(placed[(r[key], s)], key=lambda x: rank[x])
                break
            if cls == "EXPLAINED_BY_EVENT" and any(s < b and s + dt.timedelta(minutes=step) > a
                                                   for a, b in windows.get(r[key], [])):
                want = cls
                break
            if cls == "UNEXPLAINED":
                want = cls
                break
        assert r["reason"] == want


def test_rerun_has_the_same_columns(gold, gold_rerun):
    assert gold.schema == gold_rerun.schema
'''

# Never checks the grid or anything row-specific: passes when a row is removed (the mutation check rejects it).
WEAK_TESTS = '''
import re


def test_typing(gold, plan, inputs):
    assert [[f.name, re.sub(r"list<(?:item|element): ", "list<", str(f.type))] for f in gold.schema] == plan["output"]


def test_rerun_has_the_same_columns(gold, gold_rerun):
    assert gold.schema == gold_rerun.schema
'''
