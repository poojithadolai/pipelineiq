"""A tiny hand-made world of validated silver tables for the Gold tests (synthetic values, no answer key).

Two meters over two UTC days. M1 (customer C1, tariff T1) misses 10:00 on day 1 (a quarantined reading), 11:00-11:30
(an outage from 11:00 to 12:00) and 05:00 on day 2 (unexplained); T1 changes version at day 2 (rate and standing charge
double). M2 (customer C2) is installed at 12:00 on day 1 and moves from T1 to T2 at day 2 (or at 12:00 on day 2 when
the assignment windows are timestamps).
"""

from __future__ import annotations

import copy
import datetime as dt
from pathlib import Path
from typing import Any

import pyarrow as pa
import yaml

from pipelineiq.codegen.gold_plan import build_gold_plans, quarantine_keys_schema, silver_entity_schema
from pipelineiq.rulepack import RulePack, load_rule_pack

ROOT = Path(__file__).resolve().parents[1]
PACK_DIR = ROOT / "rulepacks" / "utilities_smart_meter"
UTC = dt.UTC
DAY1, DAY2 = dt.date(2013, 3, 31), dt.date(2013, 4, 1)


def at(day: dt.date, hour: int, minute: int = 0) -> dt.datetime:
    return dt.datetime(day.year, day.month, day.day, hour, minute, tzinfo=UTC)


def slots(day: dt.date) -> list[dt.datetime]:
    return [at(day, 0) + dt.timedelta(minutes=30 * i) for i in range(48)]


def table(pack: RulePack, entity: str, rows: list[dict[str, Any]]) -> pa.Table:
    schema = silver_entity_schema(pack, entity)
    full = [{f.name: r.get(f.name) for f in schema} | {"record_ref": f"{entity}|{i}", "source_table": "T00",
                                                       "flags": []} for i, r in enumerate(rows)]
    return pa.Table.from_pylist(full, schema=schema)


def timestamp_assignment_pack(tmp: Path) -> Path:
    """The utilities pack with timestamp-typed tariff assignment windows (a change can happen inside a day)."""
    raw = yaml.safe_load((PACK_DIR / "rule_pack.yaml").read_text(encoding="utf-8"))
    raw = copy.deepcopy(raw)
    for field in ("effective_from", "effective_to"):
        raw["entities"]["customer_tariff"]["fields"][field]["type"] = "timestamp"
    tmp.mkdir(parents=True, exist_ok=True)
    (tmp / "rule_pack.yaml").write_text(yaml.safe_dump(raw), encoding="utf-8")
    return tmp


def world(pack_dir: Path = PACK_DIR, change_at: dt.datetime | None = None) -> tuple[RulePack, dict, dict]:
    """(pack, plans, inputs by name). ``change_at`` moves C2's tariff change to that instant (timestamp windows)."""
    pack = load_rule_pack(pack_dir)
    plans = build_gold_plans(pack)
    missing_m1 = {at(DAY1, 10), at(DAY1, 11), at(DAY1, 11, 30), at(DAY2, 5)}
    readings = [{"meter_id": "M1", "interval_start": s, "energy_kwh": 0.5} for d in (DAY1, DAY2) for s in slots(d)
                if s not in missing_m1]
    readings += [{"meter_id": "M2", "interval_start": s, "energy_kwh": 1.0} for d in (DAY1, DAY2) for s in slots(d)
                 if s >= at(DAY1, 12)]
    switch: Any = change_at or DAY2
    tables = {
        "meter_reading": table(pack, "meter_reading", readings),
        "meter_registry": table(pack, "meter_registry", [
            {"meter_id": "M1", "customer_id": "C1", "installed_at": at(dt.date(2013, 1, 1), 0)},
            {"meter_id": "M2", "customer_id": "C2", "installed_at": at(DAY1, 12)}]),
        "customer_tariff": table(pack, "customer_tariff", [
            {"customer_id": "C1", "tariff_code": "T1", "effective_from": _bound(dt.date(2012, 1, 1), change_at)},
            {"customer_id": "C2", "tariff_code": "T1", "effective_from": _bound(dt.date(2012, 1, 1), change_at),
             "effective_to": switch},
            {"customer_id": "C2", "tariff_code": "T2", "effective_from": switch}]),
        "tariff": table(pack, "tariff", [
            {"tariff_code": "T1", "peak_rate_gbp_per_kwh": 0.10, "offpeak_rate_gbp_per_kwh": 0.05,
             "offpeak_start": "00:00", "offpeak_end": "06:00", "standing_charge_gbp_per_day": 0.24,
             "effective_from": dt.date(2012, 1, 1), "effective_to": DAY2},
            {"tariff_code": "T1", "peak_rate_gbp_per_kwh": 0.20, "offpeak_rate_gbp_per_kwh": 0.10,
             "offpeak_start": "00:00", "offpeak_end": "06:00", "standing_charge_gbp_per_day": 0.48,
             "effective_from": DAY2},
            {"tariff_code": "T2", "peak_rate_gbp_per_kwh": 0.30, "offpeak_rate_gbp_per_kwh": 0.30,
             "standing_charge_gbp_per_day": 0.0, "effective_from": dt.date(2012, 1, 1)}]),
        "meter_event": table(pack, "meter_event", [
            {"event_id": "E1", "meter_id": "M1", "event_timestamp": at(DAY1, 11), "event_type": "OUTAGE_START"},
            {"event_id": "E2", "meter_id": "M1", "event_timestamp": at(DAY1, 12), "event_type": "POWER_RESTORE"},
            {"event_id": "E3", "meter_id": "M2", "event_timestamp": at(DAY2, 3), "event_type": "TAMPER"}]),
        "meter_reading__quarantine": pa.Table.from_pylist([
            {"record_ref": "q1", "source_table": "T01", "reason_code": "MISSING_VALUE", "meter_id": "M1",
             "interval_start": at(DAY1, 10)},
            {"record_ref": "q2", "source_table": "T01", "reason_code": "BAD_TIMESTAMP", "meter_id": "M1",
             "interval_start": None}], schema=quarantine_keys_schema(pack)),
    }
    return pack, plans, tables


def _bound(day: dt.date, change_at: dt.datetime | None) -> Any:
    return at(day, 0) if change_at else day


def inputs_for(plan: dict, tables: dict) -> dict[str, pa.Table]:
    return {name: tables[name] for name in plan["inputs"]}
