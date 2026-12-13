import copy
from pathlib import Path
from typing import Any

import pytest
import yaml

from pipelineiq.rulepack import Action, RulePackError, load_rule_pack

ROOT = Path(__file__).resolve().parents[1]
UTILITIES = ROOT / "rulepacks" / "utilities_smart_meter"
TELECOM = Path(__file__).parent / "fixtures" / "rulepacks" / "telecom_min"

QUARANTINE_CODES = {
    "MISSING_VALUE", "DUP_EXACT", "DUP_CONFLICT", "NEG_CONSUMPTION", "OUTLIER_SPIKE", "BAD_TIMESTAMP",
    "ORPHAN_METER", "RETIRED_METER_READING", "VOLTAGE_OUT_OF_RANGE", "INVALID_TARIFF_CODE", "UNKNOWN_CUSTOMER",
    "REGISTER_DECREASE",
}
FLAG_CODES = {"UNIT_CONVERTED", "SCHEMA_MAPPED", "DATE_PARSED", "PII_MASKED"}


def write_variant(tmp_path: Path, mutate) -> Path:
    raw: dict[str, Any] = copy.deepcopy(yaml.safe_load((TELECOM / "rule_pack.yaml").read_text()))
    mutate(raw)
    (tmp_path / "rule_pack.yaml").write_text(yaml.safe_dump(raw), encoding="utf-8")
    return tmp_path


def test_minimal_pack_loads_with_the_same_loader() -> None:
    pack = load_rule_pack(TELECOM)
    assert pack.metadata.domain == "telecom" and len(pack.rules) == 3
    assert "Telecom proof pack" in pack.domain_brief


def test_utilities_pack_covers_codes_rules_and_gold() -> None:
    pack = load_rule_pack(UTILITIES)
    by_action = {a: {rc.code for rc in pack.reason_codes if rc.action == a} for a in Action}
    assert by_action[Action.QUARANTINE] == QUARANTINE_CODES
    assert by_action[Action.FLAG] == FLAG_CODES
    assert {r.type for r in pack.rules} == {
        "not_null", "valid_timestamp", "range", "duplicate", "reference", "validity_window",
        "monotonic_non_decreasing",
    }
    # Every BAD_TIMESTAMP rule also rejects a timestamp later than the record's load time, not only a missing one.
    assert {r.type for r in pack.rules if r.reason_code == "BAD_TIMESTAMP"} == {"valid_timestamp"}
    ranges = {r.id: r for r in pack.rules if r.type == "range"}
    assert ranges["energy_max_per_interval"].max == 25.0
    assert (ranges["voltage_range"].min, ranges["voltage_range"].max) == (180.0, 280.0)
    policies = {r.policy.value for r in pack.rules if r.type == "duplicate"}
    assert policies == {"keep_first", "quarantine_all_on_conflict"}
    gold = pack.gold
    assert gold is not None and (gold.calendar.timezone, gold.calendar.interval_minutes) == ("UTC", 30)
    assert [(o.name, o.kind.value) for o in gold.outputs] == [
        ("daily_consumption", "daily_measure"), ("daily_charge", "daily_charge"), ("gap_report", "gap_report")]
    assert gold.gap_reasons.precedence == ["QUARANTINED", "EXPLAINED_BY_EVENT", "UNEXPLAINED"]
    assert gold.gap_reasons.events.opens == ["OUTAGE_START"] and gold.gap_reasons.events.closes == ["POWER_RESTORE"]
    assert [step.entity for step in gold.pricing.lookups] == ["meter_registry", "customer_tariff", "tariff"]
    assert gold.outputs[0].column("value") == "total_kwh" and gold.outputs[1].column("labels") == "tariff_codes"
    assert "interval START" in pack.domain_brief or "interval start" in pack.domain_brief.lower()


def test_rules_never_name_physical_source_columns() -> None:
    physical = {"MeterID", "KWH", "DateTime", "meter_id_raw", "interval_start_utc", "voltage_v_raw", "RegisterKWh"}
    text = (UTILITIES / "rule_pack.yaml").read_text()
    assert not [name for name in physical if name in text]


def _gold(r: dict) -> dict:
    return r["gold"]


@pytest.mark.parametrize(
    ("mutate", "message"),
    [
        (lambda r: _gold(r)["calendar"].update(timezone="Mars/Olympus"), "unknown timezone"),
        (lambda r: _gold(r)["calendar"].update(interval_minutes=7), "must divide a day"),
        (lambda r: _gold(r)["measure"].update(value="subscriber_id"), "value must be numeric"),
        (lambda r: _gold(r)["measure"].update(timestamp="duration_sec"), "timestamp must be a timestamp"),
        (lambda r: _gold(r)["population"].update(entity="ghost"), "unknown entity"),
        (lambda r: _gold(r)["outputs"].append({"name": "bill", "kind": "daily_charge"}), "needs a pricing section"),
        (lambda r: _gold(r)["outputs"].append({"name": "gaps", "kind": "gap_report"}), "needs a gap_reasons section"),
        (lambda r: _gold(r)["outputs"].append(dict(_gold(r)["outputs"][0])), "duplicate output names"),
        (lambda r: _gold(r)["outputs"][0].update(columns={"rate": "x"}), "unknown column roles"),
        (lambda r: _gold(r).update(gap_reasons={"precedence": ["UNEXPLAINED", "QUARANTINED", "EXPLAINED_BY_EVENT"]}),
         "UNEXPLAINED last"),
        (lambda r: _gold(r).update(pricing={"lookups": [{"entity": "subscriber", "match": {"subscriber_id": "nope"}}],
                                            "rate": "plan", "label": "plan"}), "not a field of the measure"),
        (lambda r: _gold(r).update(pricing={"lookups": [{"entity": "subscriber",
                                                         "match": {"subscriber_id": "subscriber_id"}}],
                                            "rate": "plan", "label": "plan"}), "plan must be numeric"),
    ],
)
def test_bad_gold_definitions_are_rejected(tmp_path: Path, mutate, message: str) -> None:
    with pytest.raises(RulePackError, match=message):
        load_rule_pack(write_variant(tmp_path, mutate))


def test_telecom_gold_is_a_different_definition_with_the_same_loader() -> None:
    gold = load_rule_pack(TELECOM).gold
    assert gold.calendar.timezone == "Asia/Kolkata" and gold.calendar.interval_minutes == 60
    assert gold.pricing is None and gold.gap_reasons is None
    assert [(o.name, o.column("value")) for o in gold.outputs] == [("daily_talk_time", "total_duration_sec")]


@pytest.mark.parametrize(
    ("mutate", "message"),
    [
        (lambda r: r["rules"][0].update(type="teleport"), "teleport"),
        (lambda r: r["rules"][0].update(reason_code="NOT_A_CODE"), "unknown reason code"),
        (lambda r: r["rules"][0].update(entity="ghost"), "unknown entity"),
        (lambda r: r["rules"][0].update(field="ghost_field"), "unknown field"),
        (lambda r: r["rules"][2].update(ref_entity="ghost"), "unknown entity"),
        (lambda r: r["rules"][1].pop("min"), "min and/or max"),
        (lambda r: r["rules"][0].update(type="valid_timestamp"), "valid_timestamp field must be date or timestamp"),
        (lambda r: r["rules"][1].update(extra_key=1), "extra_key"),
        (lambda r: r["rules"].append(dict(r["rules"][0])), "duplicate rule ids"),
        (lambda r: r["entities"]["subscriber"]["fields"]["plan"].update(role="mystery"), "role"),
    ],
)
def test_bad_packs_are_rejected(tmp_path: Path, mutate, message: str) -> None:
    with pytest.raises(RulePackError, match=message):
        load_rule_pack(write_variant(tmp_path, mutate))


def test_missing_pack_is_rejected(tmp_path: Path) -> None:
    with pytest.raises(RulePackError, match="not found"):
        load_rule_pack(tmp_path)
