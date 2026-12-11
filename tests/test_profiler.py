import json
from pathlib import Path

import polars as pl
import pytest

from pipelineiq.landing import LandedFile, LandingResult
from pipelineiq.masking import MaskedSample, MaskResult
from pipelineiq.profiler import profile_run
from pipelineiq.settings import Settings


class FakeGate:
    def is_sensitive(self, column: str) -> bool:
        return column == "full_name"

    def mask_value(self, value, column=None):
        return MaskResult(value, {"PERSON": 1} if value == "Jane Roe" else {})

    def mask_table_sample(self, df, n=5):
        return MaskedSample(df.head(n).to_dicts(), {"PERSON": 2})


CSV = (
    "MeterID,DateTime,KWH\n"
    "M1,2013-03-27 00:30:00.0000000, 0.093 \n"
    "M1,2013-03-27 01:00:00.0000000,1.9220001\n"
    "M1,2013-03-27 01:00:00.0000000,2.5\n"
    "M2,2013-03-27 00:30:00.0000000,   \n"
    "M2,2013-02-30 00:30:00.0000000,0.2\n"
    "M2,2013-03-27 00:30:00.0000000,0.4\n"
    "M2,2013-03-27 00:30:00.0000000,0.4\n"
)
PAYLOAD = {
    "export_id": "e1",
    "batches": [
        {"batch_id": "B1", "meter_id": "M1", "unit": "kWh", "timestamp_basis": "interval_start",
         "interval_minutes": 30,
         "readings": [{"ts": "2013-03-27T00:00:00Z", "value": 0.1}, {"timestamp": "2013-03-27T00:30:00Z", "kwh": 0.2}]},
        {"batch_id": "B2", "meter_id": "M2", "unit": "Wh", "timestamp_basis": "interval_start",
         "interval_minutes": 30, "readings": [{"ts": "2013-03-27T00:00:00Z", "value": 100}]},
        {"batch_id": "B3", "meter_id": "M1", "unit": "kWh", "timestamp_basis": "interval_start",
         "interval_minutes": 30, "readings": []},
        {"batch_id": "B4", "meter_id": "M2", "unit": "kWh", "timestamp_basis": "interval_start",
         "interval_minutes": 30, "readings": []},
    ],
    "events": [{"event_id": "E1", "meter_id": "M1", "event_ts": "2013-03-27T02:00:00Z", "event_type": "OUTAGE_START"}],
}


@pytest.fixture
def landing(tmp_path: Path) -> LandingResult:
    run_dir = tmp_path / "lake" / "landing" / "run_id=run_x"
    run_dir.mkdir(parents=True)
    (run_dir / "readings.csv").write_text(CSV, encoding="utf-8")
    (run_dir / "payload.json").write_text(json.dumps(PAYLOAD), encoding="utf-8")
    pl.DataFrame({"customer_id": ["C1", "C2"], "full_name": ["Jane Roe", "Jane Roe"]}).write_csv(
        run_dir / "customer_master.csv"
    )
    files = tuple(
        LandedFile(p.name, "source" if p.name != "customer_master.csv" else "reference", p, p, "x", 1, "x", True)
        for p in sorted(run_dir.iterdir())
    )
    return LandingResult("run_x", "utilities_smart_meter", run_dir, files)


@pytest.fixture
def profile(landing: LandingResult, tmp_path: Path) -> dict:
    settings = Settings(project_root=tmp_path, storage_root=tmp_path / "lake")
    result = profile_run(landing, settings, FakeGate())
    assert result.profile_path == tmp_path / "lake" / "profile" / "run_id=run_x" / "profile.json"
    assert json.loads(result.profile_path.read_text()) == result.profile
    assert result.masked_entities_total > 0
    return result.profile


def table(profile: dict, file_name: str, name: str = "data") -> dict:
    return next(f for f in profile["files"] if f["file_name"] == file_name)["tables"][name]


def test_padding_numbers_and_datetimes(profile: dict) -> None:
    cols = table(profile, "readings.csv")["columns"]
    kwh = cols["KWH"]
    assert kwh["row_count"] == 7 and kwh["blank_count"] == 1
    assert kwh["has_leading_trailing_space"] and kwh["padded_share"] == pytest.approx(1 / 6, abs=1e-5)
    assert kwh["numeric_share"] == 1.0 and kwh["numeric_max"] == 2.5 and kwh["numeric_min"] == 0.093
    assert kwh["max_decimal_places"] == 7
    stamp = cols["DateTime"]
    assert stamp["datetime_share"] == pytest.approx(6 / 7, abs=1e-5)
    assert list(stamp["datetime_formats"]) == ["%Y-%m-%d %H:%M:%S%.f"]
    assert stamp["datetime_shaped_unparseable"] == 1
    assert stamp["datetime_unparseable_examples"] == ["2013-02-30 00:30:00.0000000"]
    assert not cols["MeterID"]["has_leading_trailing_space"]


def test_offset_and_iso_timestamps_are_detected() -> None:
    from pipelineiq.profiler import _parse_datetimes

    values = pl.Series(["2013-03-27 00:30:00.000000+00:00", "2013-03-27T00:30:00Z", "31/03/2013 99:99:00"])
    formats, parsed, unparsed = _parse_datetimes(values)
    assert sum(formats.values()) == 2 and parsed.len() == 2 and unparsed.to_list() == ["31/03/2013 99:99:00"]


def test_duplicate_counts_on_candidate_keys(profile: dict) -> None:
    check = next(
        c for c in table(profile, "readings.csv")["observations"]["duplicate_checks"]
        if c["key"] == ["MeterID", "DateTime"]
    )
    assert check["duplicate_key_groups"] == 2
    assert check["duplicate_rows"] == 3
    assert check["conflicting_key_groups"] == 2


def test_json_structures_report_drift_and_low_cardinality_fields(profile: dict) -> None:
    obs = next(f for f in profile["files"] if f["format"] == "json")["observations"]["structures"]
    batches = obs["batches[]"]
    assert batches["item_count"] == 4
    assert batches["low_cardinality_fields"]["unit"] == {"kWh": 3, "Wh": 1}
    assert batches["low_cardinality_fields"]["timestamp_basis"] == {"interval_start": 4}
    assert "batch_id" not in batches["low_cardinality_fields"]
    variants = {tuple(v["keys"]): v["count"] for v in obs["batches[].readings[]"]["key_set_variants"]}
    assert variants == {("ts", "value"): 2, ("kwh", "timestamp"): 1}


def test_sensitive_columns_expose_counts_only(profile: dict) -> None:
    col = table(profile, "customer_master.csv")["columns"]["full_name"]
    assert col["sensitive"] and col["top_values"] == [{"count": 2}]
    assert "numeric_min" not in col
    assert "Jane Roe" not in json.dumps(col)


def test_samples_come_from_the_gate_and_counts_are_totalled(profile: dict) -> None:
    assert len(table(profile, "readings.csv")["sample_rows"]) == 5
    assert profile["masking"]["entity_counts"]["PERSON"] >= 6
    assert profile["masking"]["total"] == sum(profile["masking"]["entity_counts"].values())


def test_abbreviated_month_dates_with_24h_time_are_detected_as_formats() -> None:
    import polars as pl

    from pipelineiq.profiler import _DATE_SHAPE, _parse_datetimes

    values = pl.Series(["02-Apr-2013 02:00", "03-Apr-2013 14:30:15", "04/Apr/2013 01:00", "05 Apr 2013 23:59",
                        "06-Apr-2013", "2013-04-07 10:00:00", "02-Apr-2013 25:99"])
    counts, parsed, rest = _parse_datetimes(values)
    assert counts == {"%Y-%m-%d %H:%M:%S%.f": 1, "%d-%b-%Y %H:%M:%S": 1, "%d-%b-%Y %H:%M": 1, "%d-%b-%Y": 1,
                      "%d/%b/%Y %H:%M": 1, "%d %b %Y %H:%M": 1}
    assert parsed.dt.hour().sort().to_list() == [0, 1, 2, 10, 14, 23]
    assert rest.to_list() == ["02-Apr-2013 25:99"] and rest.str.contains(_DATE_SHAPE).all()
