from pathlib import Path

import polars as pl
import pytest

from pipelineiq.readers import (
    detect_format,
    read_ami_json,
    read_csv,
    read_parquet,
    read_source,
    read_xlsx,
)

SRC = Path(__file__).resolve().parents[1] / "data/synthetic/utilities_smart_meter_v1/source_extracts"
CSV = SRC / "mdm_halfhourly_readings_20130327_20130405.csv"
JSON = SRC / "ami_gateway_payloads_20130327_20130405.json"
PARQUET = SRC / "ami_voltage_halfhourly_20130327_20130405.parquet"
XLSX = SRC / "field_operations_20130327_20130405.xlsx"


def assert_raw(df: pl.DataFrame) -> None:
    assert all(dtype == pl.String for dtype in df.dtypes)
    assert df["record_ref"].n_unique() == df.height
    assert (df["record_ref"] == df["source_file"] + "|" + df["locator"]).all()


def test_detect_format() -> None:
    assert [detect_format(p) for p in (CSV, JSON, PARQUET, XLSX)] == ["csv", "json", "parquet", "xlsx"]
    with pytest.raises(ValueError):
        detect_format("x.txt")


def test_csv_raw_strings() -> None:
    df = read_csv(CSV)
    assert df.height == 6798
    assert_raw(df)
    assert df["locator"][0] == "row=1" and df["locator"][-1] == "row=6798"
    assert df["KWH"].str.starts_with(" ").any()  # padding kept


def test_ami_json() -> None:
    out = read_ami_json(JSON)
    readings, events = out["readings"], out["events"]
    assert (readings.height, events.height) == (2914, 13)
    assert_raw(readings)
    assert_raw(events)
    for col in ("batch_id", "gateway_id", "meter_id", "unit", "timestamp_basis", "ts", "value", "timestamp", "kwh"):
        assert col in readings.columns
    assert readings["locator"][0] == "batch=0;item=0"
    assert events["locator"][0] == "event=0"
    assert readings.filter(pl.col("timestamp").is_not_null()).height == 48
    assert readings["ts"].null_count() == 48
    assert readings["meter_id"].null_count() == 0


def test_parquet() -> None:
    df = read_parquet(PARQUET)
    assert df.height == 9600
    assert_raw(df)
    assert df["locator"][-1] == "row=9600"


def test_xlsx_sheets_use_excel_rows() -> None:
    sheets = read_xlsx(XLSX)
    assert sheets["MeterRegistry"].height == 24
    assert sheets["FieldReads"].height == 52
    for df in sheets.values():
        assert_raw(df)
    assert sheets["FieldReads"]["locator"][0] == "sheet=FieldReads;row=2"


def test_read_source_dispatch() -> None:
    assert set(read_source(JSON)) == {"readings", "events"}
    assert read_source(CSV)["data"].height == 6798
