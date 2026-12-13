"""Run generated code and tests in a restricted subprocess.

Isolation: stripped environment (no secrets, nothing named PIPELINEIQ_* or VAULT_*), a temp working folder,
``python -I`` (no user site, no PYTHON* variables), CPU/memory/file-size limits, a wall-clock timeout, capped
output, a network-less namespace when the OS allows one (``unshare -rn``) and a socket block in the runner.
Not a security boundary against a determined attacker: the static check runs first and is the primary gate.
"""

from __future__ import annotations

import json
import os
import resource
import shutil
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Any

TIMEOUT_SECONDS = 60
MAX_OUTPUT_CHARS = 20_000
MEMORY_BYTES = 8 * 1024**3
MAX_FILE_BYTES = 1024**3
RUNNER = Path(__file__).with_name("_runner.py")
SILVER_RUNNER = Path(__file__).with_name("_runner_silver.py")
GOLD_RUNNER = Path(__file__).with_name("_runner_gold.py")
CONFTEST = '''
import json

import pyarrow.parquet as pq
import pytest


def pytest_addoption(parser):
    parser.addoption("--bronze", required=True)
    parser.addoption("--landed", required=True)


@pytest.fixture(scope="session")
def bronze(request):
    return pq.read_table(request.config.getoption("--bronze"))


@pytest.fixture(scope="session")
def landed(request):
    with open(request.config.getoption("--landed"), encoding="utf-8") as fh:
        return json.load(fh)
'''


@dataclass(frozen=True)
class SandboxResult:
    returncode: int
    stdout: str
    stderr: str
    timed_out: bool

    @property
    def ok(self) -> bool:
        return self.returncode == 0 and not self.timed_out

    def diagnosis(self, limit: int = 3000) -> str:
        if self.timed_out:
            return f"timed out after {TIMEOUT_SECONDS} s"
        return (self.stdout + "\n" + self.stderr).strip()[-limit:]


def _cap(text: str) -> str:
    return text if len(text) <= MAX_OUTPUT_CHARS else text[:MAX_OUTPUT_CHARS] + "\n...[output truncated]"


def clean_env(workdir: Path) -> dict[str, str]:
    """Only what a subprocess needs: no inherited variables, hence no secrets."""
    return {"PATH": "/usr/bin:/bin", "HOME": str(workdir), "TMPDIR": str(workdir), "LANG": "C.UTF-8",
            "PYTHONHASHSEED": "0", "POLARS_MAX_THREADS": "2"}


def _limits(timeout: int) -> None:
    resource.setrlimit(resource.RLIMIT_CPU, (timeout + 5, timeout + 5))
    resource.setrlimit(resource.RLIMIT_AS, (MEMORY_BYTES, MEMORY_BYTES))
    resource.setrlimit(resource.RLIMIT_FSIZE, (MAX_FILE_BYTES, MAX_FILE_BYTES))
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    os.setsid()


@lru_cache(maxsize=1)
def _netless_prefix() -> tuple[str, ...]:
    """``unshare -rn`` (empty network namespace) when this OS allows unprivileged user namespaces."""
    try:
        done = subprocess.run(["unshare", "-rn", "true"], capture_output=True, timeout=10)
    except (OSError, subprocess.SubprocessError):
        return ()
    return ("unshare", "-rn") if done.returncode == 0 else ()


def run_sandboxed(args: list[str], workdir: Path, timeout: int = TIMEOUT_SECONDS) -> SandboxResult:
    """Run ``python -I <args>`` with the restrictions above; never raises on child failure."""
    command = [*_netless_prefix(), sys.executable, "-I", *args]
    try:
        done = subprocess.run(command, cwd=workdir, env=clean_env(workdir), capture_output=True, text=True,
                              timeout=timeout, preexec_fn=lambda: _limits(timeout), errors="replace")
    except subprocess.TimeoutExpired as exc:
        out = exc.stdout.decode(errors="replace") if isinstance(exc.stdout, bytes) else (exc.stdout or "")
        return SandboxResult(-9, _cap(out), "", True)
    return SandboxResult(done.returncode, _cap(done.stdout), _cap(done.stderr), False)


def run_loader(code: str, source_path: Path, table: dict[str, Any], ctx: dict[str, Any], out_path: Path,
               timeout: int = TIMEOUT_SECONDS) -> SandboxResult:
    """Execute ``load_bronze`` from ``code`` on ``source_path``; the runner writes the Parquet at ``out_path``."""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="pipelineiq_sbx_") as tmp:
        work = Path(tmp)
        (work / "code.py").write_text(code, encoding="utf-8")
        (work / "table.json").write_text(json.dumps(table), encoding="utf-8")
        (work / "ctx.json").write_text(json.dumps(ctx), encoding="utf-8")
        staged = work / "out.parquet"
        result = run_sandboxed([str(RUNNER), "code.py", str(source_path), "table.json", "ctx.json", str(staged)],
                               work, timeout)
        if result.ok and staged.is_file():
            staged.replace(out_path) if staged.stat().st_dev == out_path.parent.stat().st_dev else out_path.write_bytes(
                staged.read_bytes())
        elif result.ok:
            return SandboxResult(1, result.stdout, "loader produced no output file", False)
        return result


def run_tests(tests: str, bronze_path: Path, landed: dict[str, Any], timeout: int = TIMEOUT_SECONDS) -> SandboxResult:
    """Run generated pytest tests against the Bronze Parquet (fixtures ``bronze`` and ``landed``)."""
    with tempfile.TemporaryDirectory(prefix="pipelineiq_sbx_") as tmp:
        work = Path(tmp)
        (work / "conftest.py").write_text(CONFTEST, encoding="utf-8")
        (work / "test_bronze.py").write_text(tests, encoding="utf-8")
        (work / "landed.json").write_text(json.dumps(landed), encoding="utf-8")
        return run_sandboxed(
            ["-m", "pytest", "-q", "-x", "--no-header", "-p", "no:cacheprovider", "--tb=short",
             f"--bronze={bronze_path}", "--landed=landed.json", "test_bronze.py"], work, timeout)


SILVER_CONFTEST = '''
import json
from pathlib import Path

import pyarrow.parquet as pq
import pytest


def pytest_addoption(parser):
    parser.addoption("--bundle", required=True)


def _bundle(request):
    return Path(request.config.getoption("--bundle"))


@pytest.fixture(scope="session")
def inputs(request):
    folder = _bundle(request) / "inputs"
    plan = json.loads((_bundle(request) / "plan.json").read_text(encoding="utf-8"))
    return {s["table_id"]: pq.read_table(folder / (s["table_id"] + ".parquet")) for s in plan["sources"]}


@pytest.fixture(scope="session")
def refs(request):
    return {p.stem: pq.read_table(p) for p in sorted((_bundle(request) / "refs").glob("*.parquet"))}


@pytest.fixture(scope="session")
def plan(request):
    return json.loads((_bundle(request) / "plan.json").read_text(encoding="utf-8"))


@pytest.fixture(scope="session")
def ctx(request):
    return json.loads((_bundle(request) / "ctx.json").read_text(encoding="utf-8"))


def _table(name):
    @pytest.fixture(scope="session")
    def fixture(request):
        return pq.read_table(_bundle(request) / (name + ".parquet"))
    return fixture


silver = _table("silver")
quarantine = _table("quarantine")
silver_rerun = _table("silver_rerun")
quarantine_rerun = _table("quarantine_rerun")
'''
OUTPUT_NAMES = ("silver", "quarantine")


def write_bundle(bundle: Path, inputs: dict[str, Any], refs: dict[str, Any], plan: dict[str, Any],
                 ctx: dict[str, Any]) -> Path:
    """Materialise the Silver run inputs as Parquet and JSON files under ``bundle`` (replaced if present)."""
    import pyarrow.parquet as pq

    if bundle.exists():
        shutil.rmtree(bundle)
    (bundle / "inputs").mkdir(parents=True)
    (bundle / "refs").mkdir()
    for table_id, table in inputs.items():
        pq.write_table(table, bundle / "inputs" / f"{table_id}.parquet")
    for entity, table in refs.items():
        pq.write_table(table, bundle / "refs" / f"{entity}.parquet")
    (bundle / "plan.json").write_text(json.dumps(plan), encoding="utf-8")
    (bundle / "ctx.json").write_text(json.dumps(ctx), encoding="utf-8")
    return bundle


def run_transform(code: str, bundle: Path, out_prefix: str, timeout: int = TIMEOUT_SECONDS,
                  runner: Path = SILVER_RUNNER, outputs: tuple[str, ...] = OUTPUT_NAMES) -> SandboxResult:
    """Run ``transform_silver`` on ``bundle`` and copy its output into the bundle.

    ``out_prefix`` is the file-name suffix: "" gives ``silver.parquet`` and ``quarantine.parquet``, "_rerun" gives
    ``silver_rerun.parquet`` and ``quarantine_rerun.parquet`` (the determinism re-run).
    """
    with tempfile.TemporaryDirectory(prefix="pipelineiq_sbx_") as tmp:
        work = Path(tmp)
        (work / "code.py").write_text(code, encoding="utf-8")
        result = run_sandboxed([str(runner), "code.py", str(bundle), str(work / "out")], work, timeout)
        if not result.ok:
            return result
        for name in outputs:
            produced = work / "out" / f"{name}.parquet"
            if not produced.is_file():
                return SandboxResult(1, result.stdout, f"transform produced no {name} output", False)
            shutil.copyfile(produced, bundle / f"{name}{out_prefix}.parquet")
        return result


def run_silver_tests(tests: str, bundle: Path, timeout: int = TIMEOUT_SECONDS, conftest: str = SILVER_CONFTEST,
                     test_file: str = "test_silver.py") -> SandboxResult:
    """Run generated pytest tests against a bundle (fixtures inputs, refs, plan, ctx, silver, quarantine, *_rerun)."""
    with tempfile.TemporaryDirectory(prefix="pipelineiq_sbx_") as tmp:
        work = Path(tmp)
        (work / "conftest.py").write_text(conftest, encoding="utf-8")
        (work / test_file).write_text(tests, encoding="utf-8")
        return run_sandboxed(
            ["-m", "pytest", "-q", "--maxfail=3", "--no-header", "-p", "no:cacheprovider", "--tb=short",
             f"--bundle={bundle}", test_file], work, timeout)


GOLD_CONFTEST = '''
import json
from pathlib import Path

import pyarrow.parquet as pq
import pytest


def pytest_addoption(parser):
    parser.addoption("--bundle", required=True)


def _bundle(request):
    return Path(request.config.getoption("--bundle"))


@pytest.fixture(scope="session")
def plan(request):
    return json.loads((_bundle(request) / "plan.json").read_text(encoding="utf-8"))


@pytest.fixture(scope="session")
def inputs(request, plan):
    return {name: pq.read_table(_bundle(request) / "inputs" / (name + ".parquet")) for name in plan["inputs"]}


@pytest.fixture(scope="session")
def ctx(request):
    return json.loads((_bundle(request) / "ctx.json").read_text(encoding="utf-8"))


@pytest.fixture(scope="session")
def gold(request):
    return pq.read_table(_bundle(request) / "gold.parquet")


@pytest.fixture(scope="session")
def gold_rerun(request):
    return pq.read_table(_bundle(request) / "gold_rerun.parquet")
'''


def run_gold_transform(code: str, bundle: Path, out_prefix: str, timeout: int = TIMEOUT_SECONDS) -> SandboxResult:
    """Run ``transform_gold`` on ``bundle``; writes ``gold{out_prefix}.parquet`` into the bundle."""
    return run_transform(code, bundle, out_prefix, timeout, runner=GOLD_RUNNER, outputs=("gold",))


def run_gold_tests(tests: str, bundle: Path, timeout: int = TIMEOUT_SECONDS) -> SandboxResult:
    """Run generated Gold tests against a bundle (fixtures inputs, plan, ctx, gold, gold_rerun)."""
    return run_silver_tests(tests, bundle, timeout, conftest=GOLD_CONFTEST, test_file="test_gold.py")
