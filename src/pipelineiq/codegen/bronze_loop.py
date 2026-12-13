"""Generate-test-heal loop for one Bronze table.

generate code -> generate tests (checked against the deterministic oracle) -> static check -> sandbox run ->
sandbox tests -> on failure heal (max ``MAX_HEAL`` attempts) -> else approval request (gate 2) and stop.
A registry hit skips generation entirely: the stored code and tests are re-run with no LLM call.
"""

from __future__ import annotations

import shutil
import tempfile
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from pipelineiq.agents.base import write_debug_transcript
from pipelineiq.agents.codegen_agents import CodeGeneratorAgent, HealerAgent, TestGeneratorAgent
from pipelineiq.codegen import sandbox
from pipelineiq.codegen.contract import CONTRACT_VERSION
from pipelineiq.codegen.landed import landed_facts, oracle_bronze, structure_of
from pipelineiq.codegen.registry import Registry, Version, fingerprint, table_schema
from pipelineiq.codegen.static_check import check_code
from pipelineiq.guarded_llm import AgentOutputError, GuardedLLM
from pipelineiq.landing import landed_files
from pipelineiq.settings import Settings
from pipelineiq.table_identity import logical_table_id

MAX_HEAL = 3
OK_STATUSES = ("passed", "reused", "evolved")  # a table/entity that produced its output
TEST_ATTEMPTS = 2
AGENT = "bronze_loop"


@dataclass
class TableResult:
    table_id: str
    source_file: str
    table: str
    status: str  # passed | reused | evolved | failed
    attempts: int = 0  # heal attempts used
    rows: int = 0
    tokens: int = 0
    llm_calls: int = 0
    version: int | None = None
    bronze_path: Path | None = None
    diagnosis: str = ""
    approval_id: int | None = None
    steps: list[str] = field(default_factory=list)


@dataclass
class BronzeContext:
    settings: Settings
    run_id: str
    profile: Mapping[str, Any]
    llm_factory: Callable[[], GuardedLLM]
    ops: Any
    registry: Registry
    on_step: Callable[[dict[str, Any]], None] | None = None
    lineage: Mapping[str, Mapping[str, str]] = field(default_factory=dict)  # kind -> logical id -> parent fingerprint
    load_ts: str = field(default_factory=lambda: datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S"))
    _llm: GuardedLLM | None = None

    def llm(self) -> GuardedLLM:
        if self._llm is None:
            self._llm = self.llm_factory()
        return self._llm

    @property
    def dsn(self) -> str:
        return self.settings.ops_db_dsn

    @property
    def bronze_dir(self) -> Path:
        return self.settings.storage_root / "bronze" / f"run_id={self.run_id}"

    def log(self, action: str, detail: dict[str, Any], outcome: str) -> None:
        self.ops.log_agent_action(self.dsn, self.run_id, AGENT, action, detail, outcome)


def table_descriptor(profile: Mapping[str, Any], source_file: str, table: str, table_id: str) -> dict[str, Any]:
    f = next(f for f in profile["files"] if f["file_name"] == source_file)
    return {"table_id": table_id, "source_file": source_file, "table": table, "format": f["format"],
            "columns": list(f["tables"][table]["columns"]), "structure": structure_of(dict(profile), source_file)}


class _Tally:
    def __init__(self) -> None:
        self.tokens = 0
        self.calls = 0

    def add(self, run: Any) -> None:
        self.tokens += run.tokens
        self.calls += 1


def _agent_run(ctx: BronzeContext, agent_cls: type, context: dict[str, Any], tally: _Tally) -> Any:
    agent = agent_cls(ctx.llm(), on_step=ctx.on_step)
    try:
        run = agent.run(context)
    except AgentOutputError as exc:
        exc.debug_path = write_debug_transcript(ctx.settings.storage_root, ctx.run_id, agent.definition, exc)  # type: ignore[attr-defined]
        raise
    tally.add(run)
    return run.output


def _evaluate(code: str, tests: str, source: Path, table: dict[str, Any], run_ctx: dict[str, str],
              facts: dict[str, Any], candidate: Path) -> tuple[str, Path | None]:
    """(diagnosis, candidate path). An empty diagnosis means static check, loader and tests all passed."""
    violations = check_code(code)
    if violations:
        return "Static check violations:\n" + "\n".join(str(v) for v in violations), None
    run = sandbox.run_loader(code, source, table, run_ctx, candidate)
    if not run.ok:
        return "Loader failed in the sandbox:\n" + run.diagnosis(), None
    tested = sandbox.run_tests(tests, candidate, facts)
    if not tested.ok:
        return "Tests failed:\n" + tested.diagnosis(), None
    return "", candidate


def _tests_hold_on_oracle(tests: str, source: Path, table: dict[str, Any], run_ctx: dict[str, str],
                          facts: dict[str, Any], work: Path) -> str:
    """Generated tests must pass on the table the deterministic readers produce; returns the failure or ''."""
    oracle = work / "oracle.parquet"
    pq.write_table(oracle_bronze(source, table["table"], run_ctx), oracle)
    result = sandbox.run_tests(tests, oracle, facts)
    return "" if result.ok else result.diagnosis()


def _fail(ctx: BronzeContext, res: TableResult, reason: str, diagnosis: str) -> TableResult:
    res.status, res.diagnosis = "failed", diagnosis
    res.approval_id = ctx.ops.create_approval_request(
        ctx.dsn, ctx.run_id, f"BRONZE_{res.table_id}", f"bronze_generation_failed: {res.table_id} ({reason})",
        [diagnosis[-1500:]],
        {"kind": "bronze_generation_failed", "table_id": res.table_id, "source_file": res.source_file,
         "heal_attempts": res.attempts, "version": res.version},
        ["retry generation after the diagnosis is reviewed", "provide a hand-written loader", "skip this table"])
    ctx.log("bronze_generation_failed", {"table_id": res.table_id, "reason": reason, "attempts": res.attempts,
                                         "approval_id": res.approval_id}, "failed")
    return res


def run_table(ctx: BronzeContext, table_id: str, source_file: str, table_name: str) -> TableResult:
    """Produce the Bronze Parquet of one table through the generate-test-heal loop (or the registry)."""
    res = TableResult(table_id, source_file, table_name, "failed")
    tally = _Tally()
    source = landed_files(ctx.settings, ctx.run_id)[source_file]
    descriptor = table_descriptor(ctx.profile, source_file, table_name, table_id)
    run_ctx = {"run_id": ctx.run_id, "load_ts": ctx.load_ts}
    facts = landed_facts(source, table_name)
    fp = fingerprint(table_schema(ctx.profile, source_file, table_name))
    llm_context = {"table": descriptor, "profile": ctx.profile}
    ctx.bronze_dir.mkdir(parents=True, exist_ok=True)
    final = ctx.bronze_dir / f"{table_id}.parquet"

    logical = logical_table_id(source_file, table_name)

    def register(code: str, tests: str, attempt: int, parent: int | None, mode: str = "generated",
                 parent_fp: str | None = None) -> Version:
        return ctx.registry.add(fp, code, tests, attempt=attempt, parent=parent, table_id=table_id, logical_id=logical,
                                mode=mode, parent_fingerprint=parent_fp)

    with tempfile.TemporaryDirectory(prefix="pipelineiq_bronze_") as tmp:
        work = Path(tmp)
        version: Version | None = ctx.registry.approved(fp)
        reused = version is not None
        baseline: str | None = None  # code of the version this one evolves from
        baseline_label = ""
        mode = "reused" if reused else "generated"
        candidate = work / "candidate.parquet"
        diagnosis, passed = "", None
        try:
            if version is not None:
                code, tests = version.code, version.tests
                ctx.log("registry_reuse", {"table_id": table_id, "fingerprint": fp, "version": version.number}, "ok")
            else:
                parent = ctx.registry.parent_candidate("bronze", logical, CONTRACT_VERSION, fp,
                                                       (ctx.lineage.get("bronze") or {}).get(logical))
                tests = ""
                feedback = ""
                for attempt in range(TEST_ATTEMPTS):
                    if attempt == 0:
                        if parent is not None:  # EVOLVE: the previous approved code is the baseline, tests are new and blind
                            baseline, baseline_label, mode = parent.code, f"{parent.fingerprint}/v{parent.number}", "evolved"
                            code = baseline
                            ctx.log("evolve_start", {"table_id": table_id, "fingerprint": fp,
                                                     "parent_fingerprint": parent.fingerprint,
                                                     "parent_version": parent.number}, "ok")
                        else:
                            code = _agent_run(ctx, CodeGeneratorAgent, llm_context, tally).code
                            ctx.log("generate_code", {"table_id": table_id, "fingerprint": fp}, "ok")
                    tests = _agent_run(ctx, TestGeneratorAgent,
                                       {**llm_context, "facts": facts, "feedback": feedback}, tally).tests
                    feedback = _tests_hold_on_oracle(tests, source, descriptor, run_ctx, facts, work)
                    if not feedback:
                        break
                    ctx.log("tests_rejected_by_oracle", {"table_id": table_id, "attempt": attempt + 1}, "retry")
                else:
                    res.tokens, res.llm_calls = tally.tokens, tally.calls
                    return _fail(ctx, res, "generated tests are wrong", f"Tests fail on the expected output:\n{feedback}")
                ctx.log("generate_tests", {"table_id": table_id}, "ok")
                version = register(code, tests, 0, parent.number if parent else None, mode,
                                   parent.fingerprint if parent else None)

            while True:
                diagnosis, passed = _evaluate(code, tests, source, descriptor, run_ctx, facts, candidate)
                while diagnosis and res.attempts < MAX_HEAL:
                    res.attempts += 1
                    ctx.log("heal", {"table_id": table_id, "attempt": res.attempts, "diagnosis": diagnosis[:500]}, "retry")
                    code = _agent_run(ctx, HealerAgent, {**llm_context, "code": code, "diagnosis": diagnosis,
                                                         "attempt": res.attempts}, tally).code
                    parent_no = version.number if version else None
                    version = register(code, tests, res.attempts, parent_no)
                    diagnosis, passed = _evaluate(code, tests, source, descriptor, run_ctx, facts, candidate)
                if diagnosis and baseline is not None:
                    # evolution failed after its heals: fall back to a fresh generation (same new tests)
                    ctx.registry.set_status(version, "failed")
                    ctx.log("evolution_failed_fallback", {"table_id": table_id, "attempts": res.attempts,
                                                          "diagnosis": diagnosis[:500]}, "retry")
                    baseline, mode, res.attempts = None, "generated", 0
                    code = _agent_run(ctx, CodeGeneratorAgent, llm_context, tally).code
                    ctx.log("generate_code", {"table_id": table_id, "fingerprint": fp}, "ok")
                    version = register(code, tests, 0, None)
                    continue
                break
        except AgentOutputError as exc:
            res.tokens, res.llm_calls = tally.tokens, tally.calls
            return _fail(ctx, res, "an agent could not produce valid output", str(exc))

        res.tokens, res.llm_calls = tally.tokens, tally.calls
        res.version = version.number if version else None
        if diagnosis or passed is None:
            if version is not None:
                ctx.registry.set_status(version, "failed")
            return _fail(ctx, res, f"still failing after {res.attempts} heal attempts", diagnosis)
        version = ctx.registry.set_status(version, "tests_passed")
        if baseline is not None:
            version = ctx.registry.record_lineage(version, baseline, baseline_label)
        shutil.copyfile(passed, final)
        res.status, res.rows, res.bronze_path = ("reused" if reused and res.attempts == 0 else
                                                 ("evolved" if baseline is not None else "passed")), \
            pq.read_metadata(final).num_rows, final
        ctx.registry.record_use(version, ctx.run_id, "reused" if res.status == "reused" else mode)
        ctx.log("bronze_written", {"table_id": table_id, "rows": res.rows, "version": res.version,
                                   "attempts": res.attempts, "llm_calls": res.llm_calls}, "ok")
    return res
