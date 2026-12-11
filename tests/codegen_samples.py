"""Hand-written stand-ins for what the generated code and tests look like (used by the fake-LLM loop tests)."""

GOOD_CODE = '''
import polars as pl
import pyarrow as pa


def load_bronze(source_path: str, table: dict, ctx: dict) -> "pyarrow.Table":
    df = pl.read_csv(source_path, infer_schema=False)
    n = df.height
    locators = [f"row={i}" for i in range(1, n + 1)]
    data = {
        "record_ref": [f"{table['source_file']}|{x}" for x in locators],
        "source_file": [table["source_file"]] * n,
        "locator": locators,
        "load_ts": [ctx["load_ts"]] * n,
        "run_id": [ctx["run_id"]] * n,
    }
    for column in df.columns:
        data[column] = df[column].to_list()
    return pa.table({k: pa.array(v, type=pa.string()) for k, v in data.items()})
'''

DROPS_LAST_ROW = GOOD_CODE.replace("n = df.height", "df = df.head(df.height - 1)\n    n = df.height")
TRIMS_VALUES = GOOD_CODE.replace("df[column].to_list()", "df[column].str.strip_chars().to_list()")
USES_OS = "import os\n" + GOOD_CODE
SYNTAX_ERROR = "def load_bronze(:\n"

GOOD_TESTS = '''
import re

import pyarrow as pa

LINEAGE = ["record_ref", "source_file", "locator", "load_ts", "run_id"]


def test_one_bronze_row_per_landed_record(bronze, landed):
    assert bronze.num_rows == landed["row_count"]


def test_record_ref_is_unique_and_not_null(bronze):
    refs = bronze.column("record_ref").to_pylist()
    assert None not in refs and len(set(refs)) == len(refs)


def test_record_ref_follows_the_locator_convention(bronze, landed):
    locators = bronze.column("locator").to_pylist()
    assert locators == landed["locators"]
    assert all(re.fullmatch(r"row=\\d+", x) for x in locators)
    assert bronze.column("record_ref").to_pylist() == [landed["file_name"] + "|" + x for x in locators]


def test_raw_values_equal_the_landed_sample(bronze, landed):
    index = {x: i for i, x in enumerate(bronze.column("locator").to_pylist())}
    for entry in landed["sample"]:
        i = index[entry["locator"]]
        for column, value in entry["values"].items():
            assert bronze.column(column)[i].as_py() == value


def test_no_column_renamed_or_dropped(bronze, landed):
    assert set(bronze.column_names) == set(LINEAGE) | set(landed["columns"])


def test_lineage_columns_are_present_and_not_null(bronze):
    for name in LINEAGE:
        assert name in bronze.column_names and bronze.column(name).null_count == 0


def test_every_column_is_a_string(bronze):
    assert all(t == pa.string() for t in bronze.schema.types)
'''

WRONG_TESTS = "def test_wrong(bronze, landed):\n    assert bronze.num_rows == 999\n"
