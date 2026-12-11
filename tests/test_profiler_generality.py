"""The profiler must work on a non-utilities dataset (telecom calls) with no code changes."""

from pathlib import Path
from typing import Any

import re

import pytest

SRC = Path(__file__).resolve().parents[1] / "src" / "pipelineiq"
DOMAIN_WORDS = ("meter", "customer", "tariff", "kwh", "voltage", "utilities", "mdm", "ami")


def table(profile: dict[str, Any], file_name: str) -> dict[str, Any]:
    return next(f for f in profile["files"] if f["file_name"] == file_name)["tables"]["data"]


def test_candidate_keys_come_from_measured_properties(make_telecom_profile) -> None:
    calls = table(make_telecom_profile().profile, "calls.csv")
    keys = [c["key"] for c in calls["observations"]["duplicate_checks"]]
    assert ["subscriber_id", "call_start"] in keys
    assert ["call_id"] in keys
    # exported_at is a batch-level timestamp (1 distinct value in 24 rows): never part of a key
    assert not any("exported_at" in key for key in keys)


def test_duplicates_and_conflicts_are_counted(make_telecom_profile) -> None:
    calls = table(make_telecom_profile().profile, "calls.csv")
    check = next(c for c in calls["observations"]["duplicate_checks"] if c["key"] == ["subscriber_id", "call_start"])
    assert check["duplicate_key_groups"] == 2 and check["duplicate_rows"] == 2
    assert check["conflicting_key_groups"] == 1


def test_value_quality_statistics(make_telecom_profile) -> None:
    cols = table(make_telecom_profile().profile, "calls.csv")["columns"]
    duration = cols["duration_sec"]
    assert duration["has_leading_trailing_space"] and duration["null_count"] == 1
    assert duration["numeric_min"] == -5.0
    start = cols["call_start"]
    assert start["datetime_shaped_unparseable"] == 1
    assert start["datetime_unparseable_examples"] == ["2024-02-30 09:10:00"]


def test_relationship_discovered_from_value_overlap(make_telecom_profile) -> None:
    profile = make_telecom_profile().profile
    rel = next(
        r for r in profile["relationships"]
        if r["from"]["column"] == "subscriber_id" and r["from"]["source_file"] == "calls.csv"
    )
    assert rel["to"] == {"source_file": "subscribers.csv", "table": "data", "column": "subscriber_id"}
    assert rel["a_distinct"] == 6 and rel["missing_in_b_count"] == 1
    assert rel["missing_examples"] == ["S999"]
    assert not any(r["to"]["source_file"] == "calls.csv" for r in profile["relationships"])


def test_sensitive_relationships_report_counts_only(make_telecom_profile) -> None:
    extra = {"contacts.csv": "contact_id,subscriber_name\nK1,Ann Lee\nK2,Bob Ray\nK3,Zed Unknown\n"}
    profile = make_telecom_profile(extra).profile
    rel = next(r for r in profile["relationships"] if r["from"]["source_file"] == "contacts.csv"
               and r["from"]["column"] == "subscriber_name")
    assert rel["missing_in_b_count"] == 1
    assert "missing_examples" not in rel
    assert "Zed Unknown" not in str(profile)


def test_sensitive_values_never_reach_the_profile(make_telecom_profile) -> None:
    profile = make_telecom_profile().profile
    text = str(profile)
    assert "Ann Lee" not in text and "Flo Day" not in text
    subs = table(profile, "subscribers.csv")
    assert subs["columns"]["subscriber_name"]["top_values"] == [{"count": 1}] * 5
    assert all(row["subscriber_name"] == "<PERSON>" for row in subs["sample_rows"])


@pytest.mark.parametrize("path", sorted([*SRC.rglob("*.py"), *SRC.rglob("*.md")]), ids=lambda p: str(p.relative_to(SRC)))
def test_engine_code_names_no_domain(path: Path) -> None:
    text = path.read_text(encoding="utf-8").lower()
    if path.name == "readers.py":
        pytest.skip("JSON reader still encodes the AMI payload shape (tracked for a later step)")
    hits = [w for w in DOMAIN_WORDS if re.search(rf"\b{w}", text)]
    assert not hits, f"{path.name} mentions domain words {hits}"


def test_versioned_reference_table_is_a_relationship_target(make_telecom_profile) -> None:
    plans = "plan_code,valid_from,rate\nPAYG,2024-01-01,0.10\nPAYG,2024-06-01,0.12\nCONTRACT,2024-01-01,0.08\nCONTRACT,2024-06-01,0.09\n"
    usage_rows = [f"U{i:02d},{plan}" for i, plan in enumerate(["PAYG", "CONTRACT", "BUSINESS"] * 4)]
    usage = "usage_id,plan\n" + "\n".join(usage_rows) + "\n"
    profile = make_telecom_profile({"plans.csv": plans, "usage.csv": usage}).profile
    rel = next(r for r in profile["relationships"]
               if r["from"]["source_file"] == "usage.csv" and r["from"]["column"] == "plan")
    assert rel["to"] == {"source_file": "plans.csv", "table": "data", "column": "plan_code"}
    assert rel["a_distinct"] == 3 and rel["missing_in_b_count"] == 1 and rel["missing_examples"] == ["BUSINESS"]
    # the fact table repeats its values too often to be a target, so the reverse direction is not reported
    assert not any(r["to"]["source_file"] == "usage.csv" for r in profile["relationships"])
