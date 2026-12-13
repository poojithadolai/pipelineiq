import copy
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from conftest import FIXTURES
from silver_support import oracle_tables, telecom_spec

from pipelineiq.codegen.sandbox import write_bundle
from pipelineiq.codegen.silver_gates import (
    conservation_problems,
    determinism_problems,
    mutated_bundle,
    output_problems,
)
from pipelineiq.codegen.silver_plan import (
    PlanError,
    build_silver_plans,
    dependency_order,
    plan_fingerprint,
    quarantine_schema,
    silver_schema,
)
from pipelineiq.codegen.silver_prepare import WHOLE_VALUE_MASK, prepare_inputs
from pipelineiq.rulepack import load_rule_pack

UTILITIES = Path(__file__).resolve().parents[1] / "rulepacks" / "utilities_smart_meter"


@pytest.fixture
def telecom(make_telecom_profile, telecom_settings):
    profile = make_telecom_profile().profile
    pack = load_rule_pack(FIXTURES / "rulepacks" / "telecom_min")
    return pack, profile


def test_entities_follow_their_references_and_rules_are_only_the_bound_ones(telecom) -> None:
    pack, profile = telecom
    plans = build_silver_plans(telecom_spec(), pack, profile)
    assert list(plans) == ["subscriber", "call_record"]  # call_record's reference rule needs validated subscribers
    assert plans["call_record"]["refs"] == {"subscriber": ["subscriber_id"]}
    assert [r["id"] for r in plans["call_record"]["rules"]] == ["duration_present", "duration_non_negative", "subscriber_exists"]
    unreferenced = build_silver_plans(telecom_spec(rules=("duration_present",)), pack, profile)
    assert [r["id"] for r in unreferenced["call_record"]["rules"]] == ["duration_present"]
    assert unreferenced["call_record"]["refs"] == {} and list(unreferenced) == ["call_record", "subscriber"]


def test_plan_resolves_the_fields_of_each_source_and_carries_no_data(telecom) -> None:
    pack, profile = telecom
    plan = build_silver_plans(telecom_spec(), pack, profile)["call_record"]
    (source,) = plan["sources"]
    by_field = {f["field"]: f for f in source["fields"]}
    assert by_field["duration_sec"]["trim"] is True and by_field["duration_sec"]["read_from"] == ["duration_sec"]
    assert by_field["call_start"]["parse"] == {"formats": ["%Y-%m-%d %H:%M:%S"], "default_format": "%Y-%m-%d %H:%M:%S",
                                                "strptime": [["%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M:%S"]]}
    assert source["input_columns"][-1] == "_seq" and "exported_at" in source["input_columns"]
    assert plan["precedence"] == ["MISSING_DURATION", "NEGATIVE_DURATION", "UNKNOWN_SUBSCRIBER"]  # definition order
    assert plan["output"]["silver"][-1] == ["flags", "list<string>"]
    assert plan["output"]["quarantine"] == [[f.name, str(f.type).replace("list<item: string>", "list<string>")]
                                            for f in quarantine_schema()]
    assert "Ann Lee" not in str(plan) and "2024-05-01" not in str(plan)


def test_fingerprint_ignores_file_names_but_follows_the_pack(telecom) -> None:
    pack, profile = telecom
    spec = telecom_spec()
    base = plan_fingerprint(build_silver_plans(spec, pack, profile)["call_record"])
    renamed = copy.deepcopy(spec)
    renamed["sources"][0].update(source_file="other_calls.csv", table="sheet")
    other = copy.deepcopy(profile)
    other["files"][0].update(file_name="other_calls.csv", tables={"sheet": profile["files"][0]["tables"]["data"]})
    renamed_plan = build_silver_plans(renamed, pack, other)["call_record"]
    assert plan_fingerprint(renamed_plan) == base
    fewer_rules = build_silver_plans(telecom_spec(rules=("duration_present",)), pack, profile)["call_record"]
    assert plan_fingerprint(fewer_rules) != base


def test_a_reference_to_an_entity_no_source_feeds_is_a_plan_error(telecom) -> None:
    pack, profile = telecom
    spec = telecom_spec()
    spec["sources"] = spec["sources"][:1]
    with pytest.raises(PlanError, match="references subscriber, which no source"):
        build_silver_plans(spec, pack, profile)


def test_circular_references_are_a_plan_error() -> None:
    with pytest.raises(PlanError, match="cycle"):
        dependency_order({"a": {"refs": {"b": []}}, "b": {"refs": {"a": []}}})


def source(table_id: str, file: str, table: str, entity: str, mappings: dict[str, str],
           transformations: list[dict[str, Any]]) -> dict[str, Any]:
    return {"table_id": table_id, "source_file": file, "table": table, "entity": entity,
            "mappings": [{"column_id": "C", "column": c, "field": f"{entity}.{f}"} for c, f in mappings.items()],
            "absent_fields": [], "transformations": [{"column_id": "C", **t} for t in transformations]}


def utilities_spec() -> tuple[dict[str, Any], dict[str, Any]]:
    flag = lambda column, code: {"op": "flag", "column": column, "reason_code": code}  # noqa: E731
    spec = {"run_id": "r", "rule_pack": "utilities_smart_meter", "targets": [], "decisions": [],
            "rule_bindings": [{"rule_id": r, "columns": {}, "parameters": {}} for r in
                              ("energy_present", "energy_non_negative", "reading_meter_registered", "register_never_decreases")],
            "sources": [
                source("T01", "ami.json", "readings", "meter_reading",
                       {"meter_id": "meter_id", "unit": "declared_unit", "ts": "interval_start", "value": "energy_kwh"},
                       [{"op": "parse_datetime", "column": "ts", "format": "%Y-%m-%dT%H:%M:%S%.f%:z"},
                        {"op": "rename_variant", "column": "timestamp", "canonical_column": "ts"},
                        {"op": "rename_variant", "column": "kwh", "canonical_column": "value"},
                        {"op": "parse_datetime", "column": "timestamp", "format": "%Y-%m-%dT%H:%M:%S%.f%:z"},
                        {"op": "unit_convert", "column": "value", "factor": 0.001, "unit_source_column": "unit",
                         "reason_code": "UNIT_CONVERTED"},
                        {"op": "unit_convert", "column": "kwh", "factor": 0.001, "unit_source_column": "unit",
                         "reason_code": "UNIT_CONVERTED"},
                        flag("timestamp", "SCHEMA_MAPPED"), flag("kwh", "SCHEMA_MAPPED")]),
                source("T06", "mdm.csv", "data", "meter_reading",
                       {"MeterID": "meter_id", "DateTime": "interval_start", "KWH": "energy_kwh"},
                       [{"op": "parse_datetime", "column": "DateTime", "format": "%Y-%m-%d %H:%M:%S%.f"},
                        {"op": "shift_interval", "column": "DateTime", "minutes": -30},
                        {"op": "trim", "column": "KWH"}, {"op": "cast_number", "column": "KWH"}]),
                source("T04", "field.xlsx", "MeterRegistry", "meter_registry",
                       {"MeterID": "meter_id", "CustomerID": "customer_id"}, []),
                source("T05", "field.xlsx", "FieldReads", "manual_read",
                       {"ReadID": "read_id", "MeterID": "meter_id", "ReadDate": "read_date", "RegisterKWh": "register_kwh",
                        "ReadBy": "read_by", "Notes": "notes"},
                       [{"op": "parse_datetime", "column": "ReadDate", "format": "%Y-%m-%d %H:%M:%S%.f"},
                        {"op": "parse_datetime", "column": "ReadDate", "format": "%d-%b-%Y %H:%M"},
                        flag("ReadDate", "DATE_PARSED"), flag("ReadBy", "PII_MASKED"), flag("Notes", "PII_MASKED")]),
                source("T07", "customer.csv", "data", "customer",
                       {"customer_id": "customer_id", "full_name": "full_name"}, [flag("full_name", "PII_MASKED")]),
            ]}
    profile = {"files": [
        {"file_name": "ami.json", "tables": {"readings": {"columns": dict.fromkeys(
            ["meter_id", "unit", "ts", "value", "timestamp", "kwh"], {})}}},
        {"file_name": "mdm.csv", "tables": {"data": {"columns": dict.fromkeys(["MeterID", "DateTime", "KWH"], {})}}},
        {"file_name": "field.xlsx", "tables": {
            "MeterRegistry": {"columns": dict.fromkeys(["MeterID", "CustomerID"], {})},
            "FieldReads": {"columns": {
                "ReadID": {}, "MeterID": {}, "RegisterKWh": {}, "ReadBy": {}, "Notes": {},
                "ReadDate": {"datetime_formats": {"%Y-%m-%d %H:%M:%S%.f": 3, "%d-%b-%Y %H:%M": 49}}}}}},
        {"file_name": "customer.csv", "tables": {"data": {"columns": dict.fromkeys(["customer_id", "full_name"], {})}}},
    ]}
    # name resolution the saved spec carries
    for s in spec["sources"]:
        for t in s["transformations"]:
            if t["op"] == "unit_convert":
                t["unit_source_column"] = "unit"
    return spec, profile


def test_utilities_plan_resolves_drift_conversion_shift_and_flags() -> None:
    spec, profile = utilities_spec()
    plans = build_silver_plans(spec, load_rule_pack(UTILITIES), profile)
    order = list(plans)
    assert order.index("meter_registry") < order.index("meter_reading")  # readings reference the registry
    reading = plans["meter_reading"]
    ami, mdm = reading["sources"]
    fields = {f["field"]: f for f in ami["fields"]}
    assert fields["interval_start"]["read_from"] == ["ts", "timestamp"]  # the drifted name is an alternate
    assert fields["energy_kwh"]["read_from"] == ["value", "kwh"]
    assert fields["energy_kwh"]["unit_convert"] == {"unit_column": "unit", "factor": 0.001, "from_unit": "Wh",
                                                    "to_unit": "kWh", "reason_code": "UNIT_CONVERTED"}
    assert {f["reason_code"]: (f["condition"], f["columns"]) for f in ami["flags"]} == {
        "UNIT_CONVERTED": ("conversion_applied", ["value", "kwh"]),
        "SCHEMA_MAPPED": ("source_name_mapped", ["timestamp", "kwh"])}
    mdm_fields = {f["field"]: f for f in mdm["fields"]}
    assert mdm_fields["interval_start"]["shift_minutes"] == -30 and mdm["flags"] == []
    assert mdm_fields["energy_kwh"]["trim"] is True and mdm_fields["declared_unit"]["absent"] is True
    assert mdm["absent_fields"] == ["declared_unit"]
    assert plans["meter_reading"]["refs"] == {"meter_registry": ["meter_id"]}


def test_flag_semantics_are_resolved_once_in_the_plan() -> None:
    spec, profile = utilities_spec()
    plans = build_silver_plans(spec, load_rule_pack(UTILITIES), profile)
    manual = plans["manual_read"]["sources"][0]
    fields = {f["field"]: f for f in manual["fields"]}
    # the default date format is the most frequent one in the profile, the other one is a non-default format
    assert fields["read_date"]["parse"]["default_format"] == "%d-%b-%Y %H:%M"
    assert fields["read_date"]["parse"]["formats"] == ["%Y-%m-%d %H:%M:%S%.f", "%d-%b-%Y %H:%M"]
    flags = {f["reason_code"]: f for f in manual["flags"]}
    assert flags["DATE_PARSED"]["condition"] == "non_default_date_format"
    # PII_MASKED is raised for free text only: ReadBy is personal data and is masked without a flag
    assert flags["PII_MASKED"]["columns"] == ["Notes"]
    assert flags["PII_MASKED"]["input_column"] == "_masked__PII_MASKED"
    assert manual["input_columns"][-1] == "_masked__PII_MASKED"
    assert plans["customer"]["sources"][0]["flags"] == []  # only personal data: the masking flag never applies


def test_unit_conversion_needs_a_pack_convention_for_the_units() -> None:
    spec, profile = utilities_spec()
    pack = load_rule_pack(UTILITIES)
    pack = pack.model_copy(update={"conventions": [c for c in pack.conventions if c.id != "unit_conversion"]})
    with pytest.raises(PlanError, match="from_unit/to_unit"):
        build_silver_plans(spec, pack, profile)


def fake_gate() -> Any:
    def mask_value(value, column=None):
        text = "<PERSON>" if column == "ReadBy" else value.replace("Ann", "<PERSON>")
        return SimpleNamespace(text=text)

    return SimpleNamespace(mask_value=mask_value, is_sensitive=lambda column: column == "ReadBy")


def test_prepare_masks_adds_sequence_numbers_and_flags_only_changed_free_text() -> None:
    spec, profile = utilities_spec()
    plans = build_silver_plans(spec, load_rule_pack(UTILITIES), profile)
    plan = plans["manual_read"]
    bronze = pa.table({"record_ref": ["a", "b", "c"], "ReadID": ["1", "2", "3"], "MeterID": ["m", "m", "m"],
                       "ReadDate": ["x"] * 3, "RegisterKWh": ["1"] * 3, "ReadBy": ["Ann", "Bo", None],
                       "Notes": ["call Ann", "fine", ""]})
    out = prepare_inputs(plan, {"T05": bronze}, fake_gate())["T05"]
    assert out.column("ReadBy").to_pylist() == ["<PERSON>", "<PERSON>", None]  # personal data: always masked
    assert out.column("Notes").to_pylist() == ["call <PERSON>", "fine", ""]
    assert out.column("_masked__PII_MASKED").to_pylist() == [True, False, False]  # ReadBy changed too, no flag for it
    assert out.column("_seq").to_pylist() == [0, 1, 2]


def test_prepare_numbers_records_over_all_sources_and_masks_unknown_personal_columns(telecom, telecom_gate) -> None:
    pack, profile = telecom
    plans = build_silver_plans(telecom_spec(), pack, profile)
    tables = oracle_tables()
    subscribers = prepare_inputs(plans["subscriber"], {"T02": tables["T02"]}, telecom_gate)["T02"]
    assert set(subscribers.column("subscriber_name").to_pylist()) == {"<PERSON>"}
    assert subscribers.column("_seq").to_pylist() == list(range(6))
    unknown = SimpleNamespace(mask_value=lambda v, c=None: SimpleNamespace(text=v), is_sensitive=lambda c: False)
    names = prepare_inputs(plans["subscriber"], {"T02": tables["T02"]}, unknown)["T02"]
    assert set(names.column("subscriber_name").to_pylist()) == {WHOLE_VALUE_MASK}  # never left in clear


def good_outputs(telecom_pair) -> tuple[dict[str, Any], dict[str, pa.Table], pa.Table, pa.Table]:
    pack, profile, gate = telecom_pair
    plan = build_silver_plans(telecom_spec(), pack, profile)["call_record"]
    inputs = {"T01": pa.table({"record_ref": ["r1", "r2", "r3"]})}
    silver = pa.Table.from_pylist(
        [{"record_ref": "r1", "source_table": "T01", "subscriber_id": "S1", "call_start": None, "duration_sec": 3.0, "flags": []}],
        schema=silver_schema(plan))
    quarantine = pa.Table.from_pylist(
        [{"record_ref": "r2", "source_table": "T01", "reason_code": "MISSING_DURATION", "rule_ids": ["duration_present"],
          "raw_values": "{}"},
         {"record_ref": "r3", "source_table": "T01", "reason_code": "NEGATIVE_DURATION",
          "rule_ids": ["duration_non_negative", "subscriber_exists"], "raw_values": "{}"}], schema=quarantine_schema())
    return plan, inputs, silver, quarantine


@pytest.fixture
def pair(telecom, telecom_gate):
    return (*telecom, telecom_gate)


def test_gates_accept_a_correct_output(pair) -> None:
    plan, inputs, silver, quarantine = good_outputs(pair)
    assert output_problems(plan, inputs, silver, quarantine) == []


def with_rows(table: pa.Table, rows: list[dict[str, Any]]) -> pa.Table:
    return pa.Table.from_pylist(rows, schema=table.schema)


def test_conservation_detects_lost_repeated_and_invented_records(pair) -> None:
    plan, inputs, silver, quarantine = good_outputs(pair)
    lost = quarantine.slice(1)
    assert "1 input records are in neither silver nor quarantine: r2" in output_problems(plan, inputs, silver, lost)[0]
    both = with_rows(silver, silver.to_pylist() + [{**silver.to_pylist()[0], "record_ref": "r2"}])
    assert "appear more than once" in output_problems(plan, inputs, both, quarantine)[0]
    invented = with_rows(quarantine, quarantine.to_pylist() + [{**quarantine.to_pylist()[0], "record_ref": "zz"}])
    assert "not in the input: zz" in " ".join(output_problems(plan, inputs, silver, invented))
    assert conservation_problems(inputs, silver, quarantine) == []


def test_reason_code_precedence_rule_order_and_vocabulary_are_enforced(pair) -> None:
    plan, inputs, silver, quarantine = good_outputs(pair)
    rows = quarantine.to_pylist()

    def problems(**change: Any) -> str:
        return " ".join(output_problems(plan, inputs, silver, with_rows(quarantine, [{**rows[1], **change}, rows[0]])))

    assert "precedence gives NEGATIVE_DURATION" in problems(reason_code="UNKNOWN_SUBSCRIBER")
    assert "not a QUARANTINE code" in problems(reason_code="NOPE")
    assert "not in plan rule order" in problems(rule_ids=["subscriber_exists", "duration_non_negative"])
    assert "distinct plan rule ids" in problems(rule_ids=["ghost"])
    assert "not valid JSON" in problems(raw_values="{") and "not a JSON object" in problems(raw_values="[1]")


def test_flags_must_be_listed_for_the_source_sorted_and_distinct(pair) -> None:
    plan, inputs, silver, quarantine = good_outputs(pair)
    row = silver.to_pylist()[0]
    for flags in (["PII_MASKED"], ["B", "A"]):
        bad = with_rows(silver, [{**row, "flags": flags}])
        assert "carry flags that do not apply" in " ".join(output_problems(plan, inputs, bad, quarantine))


def test_wrong_schema_wrong_source_table_and_nondeterminism_are_reported(pair) -> None:
    plan, inputs, silver, quarantine = good_outputs(pair)
    assert "silver schema differs" in output_problems(plan, inputs, silver.drop_columns(["flags"]), quarantine)[0]
    assert "wrong source_table" in " ".join(output_problems(
        plan, inputs, with_rows(silver, [{**silver.to_pylist()[0], "source_table": "T09"}]), quarantine))
    shifted = with_rows(silver, [{**silver.to_pylist()[0], "duration_sec": 4.0}])
    assert determinism_problems(silver, quarantine, silver, quarantine) == []
    assert "silver differs between two runs" in determinism_problems(silver, quarantine, shifted, quarantine)[0]


def test_schema_comparison_survives_a_parquet_round_trip(pair, tmp_path) -> None:
    plan, inputs, silver, quarantine = good_outputs(pair)
    pq.write_table(silver, tmp_path / "s.parquet")
    pq.write_table(quarantine, tmp_path / "q.parquet")
    assert output_problems(plan, inputs, pq.read_table(tmp_path / "s.parquet"), pq.read_table(tmp_path / "q.parquet")) == []


def test_mutated_bundle_drops_exactly_one_record(pair, tmp_path) -> None:
    plan, inputs, silver, quarantine = good_outputs(pair)
    bundle = write_bundle(tmp_path / "b", inputs, {}, plan, {"run_id": "r"})
    pq.write_table(silver, bundle / "silver.parquet")
    pq.write_table(quarantine, bundle / "quarantine.parquet")
    mutated = mutated_bundle(bundle, tmp_path)
    assert pq.read_table(mutated / "silver.parquet").num_rows == 0 and pq.read_table(mutated / "quarantine.parquet").num_rows == 2
    assert pq.read_table(bundle / "silver.parquet").num_rows == 1  # the original is untouched
    pq.write_table(silver.slice(0, 0), bundle / "silver.parquet")
    pq.write_table(quarantine.slice(0, 0), bundle / "quarantine.parquet")
    assert mutated_bundle(bundle, tmp_path) is None


def test_chrono_formats_get_deterministic_python_equivalents() -> None:
    from pipelineiq.codegen.silver_plan import strptime_formats

    assert strptime_formats("%Y-%m-%d %H:%M:%S%.f") == ["%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M:%S.%f"]
    assert strptime_formats("%Y-%m-%dT%H:%M:%S%.f%:z") == ["%Y-%m-%dT%H:%M:%S%z", "%Y-%m-%dT%H:%M:%S.%f%z"]
    assert strptime_formats("%d-%b-%Y %H:%M") == ["%d-%b-%Y %H:%M"] and strptime_formats("%Y-%m-%d") == ["%Y-%m-%d"]
    import datetime as dt
    for text in ("2009-10-26 00:00:00", "2009-10-26 00:00:00.5"):  # the registry values that once all became null
        assert any(_parses(text, f) for f in strptime_formats("%Y-%m-%d %H:%M:%S%.f"))
    assert dt.datetime.strptime("2013-04-01T00:30:00+00:00", strptime_formats("%Y-%m-%dT%H:%M:%S%.f%:z")[0]).utcoffset() \
        == dt.timedelta(0)


def _parses(text: str, fmt: str) -> bool:
    import datetime as dt

    try:
        dt.datetime.strptime(text, fmt)
        return True
    except ValueError:
        return False


def test_plan_carries_python_formats_without_changing_the_fingerprint() -> None:
    spec, profile = utilities_spec()
    plans = build_silver_plans(spec, load_rule_pack(UTILITIES), profile)
    parse = {f["field"]: f for f in plans["manual_read"]["sources"][0]["fields"]}["read_date"]["parse"]
    assert parse["strptime"] == [["%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M:%S%.f"],
                                 ["%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S%.f"], ["%d-%b-%Y %H:%M", "%d-%b-%Y %H:%M"]]
    stripped = copy.deepcopy(plans["manual_read"])
    for f in stripped["sources"][0]["fields"]:
        if f.get("parse"):
            del f["parse"]["strptime"]
    assert plan_fingerprint(stripped) == plan_fingerprint(plans["manual_read"])  # derived, so stored code stays reusable


def test_contract_and_test_instructions_agree_that_a_null_date_never_quarantines_by_itself() -> None:
    from pipelineiq.agents.agent_spec import load_agent_spec
    from pipelineiq.codegen.silver_contract import SILVER_CONTRACT

    assert "Neither sends the record to quarantine by itself" in SILVER_CONTRACT
    assert "never translate `parse.formats` yourself" in SILVER_CONTRACT.replace("\n   ", " ")
    tester = load_agent_spec("silver_test_generator").instructions
    assert "never\n   assert that it is absent from silver" in tester or "never assert that it is absent" in tester
    assert "not in silver" not in tester


def test_contract_defines_valid_timestamp_and_bronze_aware_schema_flag() -> None:
    from pipelineiq.codegen.silver_contract import RULE_SEMANTICS
    from pipelineiq.rulepack import FLAG_SEMANTICS, FlagCondition

    assert "load_ts" in RULE_SEMANTICS["valid_timestamp"] and "after" in RULE_SEMANTICS["valid_timestamp"]
    assert "never on whether the preferred column exists" in FLAG_SEMANTICS[FlagCondition.SOURCE_NAME_MAPPED]
    instructions = (Path(__file__).resolve().parents[1] / "src" / "pipelineiq" / "agents" / "definitions"
                    / "silver_test_generator.md").read_text(encoding="utf-8")
    assert "preferred AND" in instructions
