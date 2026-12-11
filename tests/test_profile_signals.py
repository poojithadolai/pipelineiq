from pipelineiq.profile_signals import detect_signals, signals_prompt


def col(**kw):
    base = {"row_count": 100, "null_count": 0, "blank_count": 0, "padded_share": 0, "numeric_share": 0.0,
            "datetime_share": 0.0, "datetime_formats": {}, "datetime_shaped_unparseable": 0,
            "distinct_count": 10, "sensitive": False}
    return {**base, **kw}


def by_type(signals):
    return {(s.issue_type, s.column) for s in signals}


def test_signals_on_telecom_fixture(make_telecom_profile) -> None:
    signals = detect_signals(make_telecom_profile().profile)
    kinds = by_type(signals)
    assert ("missing_values", "duration_sec") in kinds
    assert ("whitespace_padding", "duration_sec") in kinds
    assert ("invalid_dates", "call_start") in kinds
    assert ("outlier_candidates", "duration_sec") in kinds
    assert ("orphan_references", "subscriber_id") in kinds
    assert any(s.issue_type == "duplicate_keys" for s in signals)
    assert any(s.issue_type == "conflicting_duplicates" for s in signals)
    assert ("outlier_candidates", "call_id") not in kinds
    assert [s.id for s in signals] == [f"S{n:03d}" for n in range(1, len(signals) + 1)]
    orphan = next(s for s in signals if s.issue_type == "orphan_references")
    assert orphan.evidence["missing_in_b"] == 1 and orphan.evidence["missing_examples"] == ["S999"]


def test_signals_on_a_utilities_like_profile() -> None:
    profile = {
        "files": [
            {"file_name": "gw.json", "observations": {"structures": {
                "batches[]": {"item_count": 4, "key_set_variants": [{"keys": ["a"], "count": 3}],
                              "low_cardinality_fields": {"unit": {"kWh": 3, "Wh": 1}, "basis": {"start": 4}}},
                "batches[].readings[]": {"item_count": 9, "low_cardinality_fields": {},
                                         "key_set_variants": [{"keys": ["ts", "value"], "count": 6},
                                                              {"keys": ["kwh", "timestamp"], "count": 3}]}}},
             "tables": {"readings": {"columns": {}, "observations": {}}}},
            {"file_name": "m.csv", "observations": {}, "tables": {"data": {
                "columns": {
                    "ts": col(datetime_share=0.9, numeric_share=0.1, datetime_formats={"f1": 80, "f2": 10},
                              datetime_shaped_unparseable=3),
                    "kwh": col(numeric_share=1.0, numeric_min=-1.0, numeric_max=99.0, padded_share=0.4, null_count=5),
                },
                "observations": {"duplicate_checks": [
                    {"key": ["id", "ts"], "keyed_rows": 90, "duplicate_rows": 4, "duplicate_key_groups": 3,
                     "conflicting_key_groups": 1}]}}}},
        ],
        "relationships": [{"from": {"source_file": "m.csv", "table": "data", "column": "id"},
                           "to": {"source_file": "r.csv", "table": "data", "column": "id"},
                           "a_distinct": 5, "missing_in_b_count": 1, "missing_examples": ["X9"]},
                          {"from": {"source_file": "m.csv", "table": "data", "column": "ok"},
                           "to": {"source_file": "r.csv", "table": "data", "column": "id"},
                           "a_distinct": 5, "missing_in_b_count": 0}],
    }
    signals = detect_signals(profile)
    kinds = by_type(signals)
    assert ("schema_drift", None) in kinds and ("mixed_units", "unit") in kinds
    assert ("mixed_units", "basis") not in kinds
    assert {k for k, _ in kinds} == {
        "schema_drift", "mixed_units", "missing_values", "whitespace_padding", "invalid_dates",
        "mixed_date_formats", "outlier_candidates", "duplicate_keys", "conflicting_duplicates", "orphan_references",
    }
    outlier = next(s for s in signals if s.issue_type == "outlier_candidates")
    assert outlier.evidence == {"numeric_min": -1.0, "numeric_max": 99.0}
    text = signals_prompt(signals)
    assert text.splitlines()[0].startswith("S001 ") and "m.csv/data.kwh" in text
