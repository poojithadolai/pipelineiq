import json
import os
import textwrap
from pathlib import Path

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pipelineiq.codegen import sandbox
from pipelineiq.codegen.landed import landed_facts, sample_indices
from pipelineiq.codegen.registry import Registry, fingerprint, sha256_text, table_schema
from pipelineiq.codegen.static_check import check_code

GOOD = textwrap.dedent('''
    import json
    import pyarrow as pa
    import polars as pl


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
        for c in df.columns:
            data[c] = df[c].to_list()
        return pa.table({k: pa.array(v, type=pa.string()) for k, v in data.items()})
''')


def rules(source: str, **kw) -> set[str]:
    return {v.rule for v in check_code(source, **kw)}


def wrap(body: str) -> str:
    return GOOD + "\n" + textwrap.dedent(body)


# ---------------------------------------------------------------- static check
def test_good_code_has_no_violations() -> None:
    assert check_code(GOOD) == []


@pytest.mark.parametrize("snippet,rule", [
    ("import os", "import"), ("import subprocess", "import"), ("import socket", "import"),
    ("import requests", "import"), ("from urllib.request import urlopen", "import"), ("import sys", "import"),
    ("from . import x", "import"), ("eval('1')", "banned-call"), ("exec('x=1')", "banned-call"),
    ("compile('1', 'f', 'eval')", "banned-call"), ("__import__('os')", "banned-call"),
    ("getattr(json, 'loads')", "banned-call"), ("open('/etc/passwd')", "path"),
    ("open(source_path, 'w')", "write"), ("pl.read_csv('data.csv')", "path"),
    ("x = '/etc/passwd'", "path"), ("x = 'http://evil'", "path"), ("x = '../secret'", "path"),
    ("from pathlib import Path\nPath('out.txt').write_text('x')", "write"),
    ("pl.DataFrame().write_parquet('x')", "write"), ("open(source_path).__class__", "dunder"),
])
def test_each_violation_type_is_reported(snippet: str, rule: str) -> None:
    assert rule in rules(wrap(snippet))


def test_env_access_and_sql_side_effects_are_rejected() -> None:
    assert "env" in rules(wrap("import json\nx = environ"))
    assert "sql" in rules(wrap("import duckdb\nduckdb.sql(\"COPY t TO 'x'\")"))
    assert "sql" in rules(wrap("import duckdb\nduckdb.sql('ATTACH db')"))


def test_open_for_reading_the_source_is_allowed_other_paths_are_not() -> None:
    assert check_code(wrap("with open(source_path, encoding='utf-8') as fh:\n    json.load(fh)")) == []
    assert "path" in rules(wrap("open(other)"))
    assert "path" in rules(wrap("open(source_path + '.bak')"))


def test_entrypoint_signature_must_be_exact() -> None:
    assert "entrypoint" in rules("import json\n")
    for bad in (
        'def load_bronze(path: str, table: dict, ctx: dict) -> "pyarrow.Table":\n    pass',
        'def load_bronze(source_path, table, ctx):\n    pass',
        'def load_bronze(source_path: str, table: dict) -> "pyarrow.Table":\n    pass',
        'def load_bronze(source_path: str, table: dict, ctx: dict, extra=1) -> "pyarrow.Table":\n    pass',
        'def load_bronze(source_path: str, table: dict, ctx: dict) -> int:\n    pass',
    ):
        assert "entrypoint" in rules(bad), bad
    assert check_code('import pyarrow\ndef load_bronze(source_path: str, table: dict, ctx: dict) -> pyarrow.Table:\n    pass') == []


def test_violations_carry_line_numbers_and_syntax_errors_are_reported() -> None:
    found = check_code(wrap("import os"))
    assert found[0].line > 1 and "line" in str(found[0])
    assert check_code("def broken(:\n")[0].rule == "syntax"


def test_test_mode_allows_pytest_but_not_file_access() -> None:
    src = "import pytest\n\ndef test_x(bronze, landed):\n    assert bronze.num_rows == landed['row_count']\n"
    assert check_code(src, entrypoint=False, tests=True) == []
    assert "import" in rules(src, entrypoint=False)  # pytest is not allowed in loader code
    assert "path" in rules("def test_x():\n    open('f')\n", entrypoint=False, tests=True)
    assert "import" in rules("import os\n", entrypoint=False, tests=True)


# ---------------------------------------------------------------- registry
SCHEMA = {"format": "csv", "table": "data", "columns": [["a", "text"], ["b", "number"]], "structure": {}}


def test_fingerprint_depends_on_schema_not_on_anything_else() -> None:
    assert fingerprint(SCHEMA) == fingerprint(json.loads(json.dumps(SCHEMA)))
    assert fingerprint(SCHEMA) != fingerprint({**SCHEMA, "columns": [["a", "text"]]})
    assert fingerprint(SCHEMA) != fingerprint({**SCHEMA, "format": "parquet"})


def test_table_schema_ignores_data_values(make_telecom_profile) -> None:
    profile = make_telecom_profile().profile
    schema = table_schema(profile, "calls.csv", "data")
    assert schema["format"] == "csv" and [c for c, _ in schema["columns"]][:2] == ["call_id", "subscriber_id"]
    assert "24" not in json.dumps(schema)  # no row counts or values
    renamed = json.loads(json.dumps(profile))
    renamed["files"][0]["file_name"] = "other.csv"
    assert fingerprint(table_schema(renamed, "other.csv", "data")) == fingerprint(schema)


def test_registry_versions_status_and_reuse(tmp_path: Path) -> None:
    reg = Registry(tmp_path)
    fp = fingerprint(SCHEMA)
    assert reg.approved(fp) is None
    v1 = reg.add(fp, "code1", "tests1", attempt=0, parent=None, table_id="T01")
    assert v1.number == 1 and v1.status == "generated" and reg.approved(fp) is None
    v2 = reg.add(fp, "code2", "tests1", attempt=1, parent=1)
    assert v2.number == 2 and v2.meta["parent_version"] == 1 and v2.meta["sha256"] == sha256_text("code2")
    reg.set_status(v1, "failed")
    reg.set_status(v2, "tests_passed")
    again = Registry(tmp_path).approved(fp)  # a fresh registry object sees the persisted approval
    assert again.number == 2 and again.code == "code2" and again.tests == "tests1"
    assert (tmp_path / "generated" / fp / "v2" / "meta.json").is_file()
    assert Registry(tmp_path).approved(fingerprint({**SCHEMA, "table": "other"})) is None
    with pytest.raises(ValueError):
        reg.set_status(v1, "bogus")


def test_a_tampered_version_is_not_reused(tmp_path: Path) -> None:
    reg = Registry(tmp_path)
    fp = fingerprint(SCHEMA)
    v = reg.add(fp, "code", "tests", 0, None)
    reg.set_status(v, "tests_passed")
    (v.path / "code.py").write_text("changed", encoding="utf-8")
    assert reg.approved(fp) is None


# ---------------------------------------------------------------- sandbox
CSV = "id,name\n1,a\n2,b\n"


def run(code: str, tmp_path: Path, timeout: int = 20):
    src = tmp_path / "f.csv"
    src.write_text(CSV, encoding="utf-8")
    out = tmp_path / "out" / "bronze.parquet"
    table = {"table_id": "T01", "source_file": "f.csv", "table": "data", "format": "csv", "columns": ["id", "name"]}
    return sandbox.run_loader(code, src, table, {"run_id": "r1", "load_ts": "2026-01-01 00:00:00"}, out, timeout), out


def test_loader_runs_in_the_sandbox_and_writes_parquet(tmp_path: Path) -> None:
    result, out = run(GOOD, tmp_path)
    assert result.ok, result.diagnosis()
    table = pq.read_table(out)
    assert table.num_rows == 2 and table.column("record_ref").to_pylist() == ["f.csv|row=1", "f.csv|row=2"]


def test_sandbox_times_out(tmp_path: Path) -> None:
    code = GOOD + "\nimport itertools\nfor _ in itertools.count():\n    pass\n"
    result, _ = run(code, tmp_path, timeout=2)
    assert result.timed_out and not result.ok and "timed out" in result.diagnosis()


def test_sandbox_does_not_leak_environment_secrets(tmp_path: Path, monkeypatch) -> None:
    for name in ("PIPELINEIQ_DB_PASSWORD", "VAULT_TOKEN", "AWS_SECRET", "MY_SECRET"):
        monkeypatch.setenv(name, "s3cret")
    script = tmp_path / "env.py"
    script.write_text("import os, json\nprint(json.dumps(sorted(os.environ)))\n")
    result = sandbox.run_sandboxed([str(script)], tmp_path)
    assert result.ok
    names = json.loads(result.stdout)
    assert not [n for n in names if n.startswith(("PIPELINEIQ_", "VAULT_")) or "SECRET" in n]
    assert "s3cret" not in result.stdout + result.stderr
    assert sandbox.clean_env(tmp_path)["HOME"] == str(tmp_path) and "PIPELINEIQ_DB_PASSWORD" not in sandbox.clean_env(tmp_path)


def test_sandbox_blocks_network(tmp_path: Path) -> None:
    code = GOOD + "\nimport socket\nsocket.create_connection(('127.0.0.1', 9), timeout=2)\n"
    result, _ = run(code, tmp_path)
    assert not result.ok and ("PermissionError" in result.stderr or "network" in result.stderr)


def test_sandbox_runs_in_a_temp_cwd_and_caps_output(tmp_path: Path, monkeypatch) -> None:
    script = tmp_path / "pwd.py"
    script.write_text("import os\nprint(os.getcwd())\nprint('x' * 100000)\n")
    result = sandbox.run_sandboxed([str(script)], tmp_path)
    assert result.stdout.splitlines()[0] == str(tmp_path) or Path(result.stdout.splitlines()[0]).samefile(tmp_path)
    assert len(result.stdout) <= sandbox.MAX_OUTPUT_CHARS + 50 and "truncated" in result.stdout


def test_loader_failure_and_wrong_return_type_are_reported(tmp_path: Path) -> None:
    bad = 'def load_bronze(source_path: str, table: dict, ctx: dict) -> "pyarrow.Table":\n    return 42\n'
    result, out = run(bad, tmp_path)
    assert not result.ok and "pyarrow.Table" in result.diagnosis() and not out.exists()


def test_generated_tests_run_against_the_bronze_fixture(tmp_path: Path) -> None:
    _, out = run(GOOD, tmp_path)
    landed = {"row_count": 2, "locators": ["row=1", "row=2"]}
    passing = "def test_rows(bronze, landed):\n    assert bronze.num_rows == landed['row_count']\n"
    failing = "def test_rows(bronze, landed):\n    assert bronze.num_rows == 3\n"
    assert sandbox.run_tests(passing, out, landed).ok
    bad = sandbox.run_tests(failing, out, landed)
    assert not bad.ok and "assert 2 == 3" in bad.diagnosis()


# ---------------------------------------------------------------- landed facts
def test_sample_indices_are_deterministic_and_cover_the_ends() -> None:
    assert sample_indices(5) == [0, 1, 2, 3, 4]
    idx = sample_indices(1000)
    assert idx[0] == 0 and idx[-1] == 999 and len(idx) == 25 and idx == sample_indices(1000)


def test_landed_facts_from_a_csv(tmp_path: Path) -> None:
    path = tmp_path / "f.csv"
    path.write_text(CSV, encoding="utf-8")
    facts = landed_facts(path, "data")
    assert facts["row_count"] == 2 and facts["locators"] == ["row=1", "row=2"] and facts["columns"] == ["id", "name"]
    assert facts["record_refs"][0] == "f.csv|row=1" and facts["sample"][1] == {
        "locator": "row=2", "values": {"id": "2", "name": "b"}}
    with pytest.raises(KeyError):
        landed_facts(path, "nope")
