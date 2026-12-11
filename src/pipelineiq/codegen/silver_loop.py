"""Generate-test-heal loop for one Silver entity (the Bronze pattern, with deterministic platform gates).

generate code -> generate tests (blind to the code) -> static check -> sandbox run (twice) -> platform gates (output
schema, conservation, reason codes, flags, determinism) -> generated tests -> mutation check of the tests -> on failure
heal (max ``MAX_HEAL``), else an approval request (gate ``silver_generation_failed``) and stop. A registry hit skips
generation: the stored code and tests are re-run with no LLM call. Tests are never edited by the Healer; a test that
seems wrong is a human decision.
"""

from __future__ import annotations

import shutil
import tempfile
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from pipelineiq.agents.silver_agents import SilverCodeGeneratorAgent, SilverHealerAgent, SilverTestGeneratorAgent
from pipelineiq.codegen import sandbox
from pipelineiq.codegen.bronze_loop import MAX_HEAL, TEST_ATTEMPTS, _agent_run, _Tally
from pipelineiq.codegen.registry import Registry, Version
from pipelineiq.codegen.silver_contract import SILVER_CONTRACT_VERSION
from pipelineiq.codegen.silver_gates import determinism_problems, mutated_bundle, output_problems
from pipelineiq.codegen.silver_plan import plan_fingerprint
from pipelineiq.codegen.static_check import check_code
from pipelineiq.guarded_llm import AgentOutputError, GuardedLLM
from pipelineiq.settings import Settings

AGENT = "silver_loop"


@dataclass
class EntityResult:
    entity: str
    status: str  # passed | reused | failed | skipped
    attempts: int = 0  # heal attempts used
    input_rows: int = 0
    silver_rows: int = 0
    quarantine_rows: int = 0
    tokens: int = 0
    llm_calls: int = 0
    version: int | None = None
    silver_path: Path | None = None
    quarantine_path: Path | None = None
    diagnosis: str = ""
    approval_id: int | None = None


@dataclass
class SilverContext:
    settings: Settings
    run_id: str
    profile: Mapping[str, Any]
    llm_factory: Callable[[], GuardedLLM]
    ops: Any
    registry: Registry
    on_step: Callable[[dict[str, Any]], None] | None = None
    _llm: GuardedLLM | None = field(default=None, repr=False)

    def llm(self) -> GuardedLLM:
        if self._llm is None:
            self._llm = self.llm_factory()
        return self._llm

    @property
    def dsn(self) -> str:
        return self.settings.ops_db_dsn

    @property
    def silver_dir(self) -> Path:
        return self.settings.storage_root / "silver" / f"run_id={self.run_id}"

    @property
    def quarantine_dir(self) -> Path:
        return self.settings.storage_root / "quarantine" / f"run_id={self.run_id}"

    def log(self, action: str, detail: dict[str, Any], outcome: str) -> None:
        self.ops.log_agent_action(self.dsn, self.run_id, AGENT, action, detail, outcome)


def evaluate(code: str, tests: str, bundle: Path, plan: Mapping[str, Any], inputs: Mapping[str, pa.Table]) -> str:
    """Empty when static check, both runs, platform gates and generated tests all pass; else the diagnosis."""
    violations = check_code(code, silver=True)
    if violations:
        return "Static check violations:\n" + "\n".join(str(v) for v in violations)
    for suffix in ("", "_rerun"):
        run = sandbox.run_transform(code, bundle, suffix)
        if not run.ok:
            return "Transform failed in the sandbox:\n" + run.diagnosis()
    silver, quarantine = pq.read_table(bundle / "silver.parquet"), pq.read_table(bundle / "quarantine.parquet")
    problems = output_problems(plan, inputs, silver, quarantine) + determinism_problems(
        silver, quarantine, pq.read_table(bundle / "silver_rerun.parquet"),
        pq.read_table(bundle / "quarantine_rerun.parquet"))
    if problems:
        return "Platform gate failures:\n" + "\n".join(f"- {p}" for p in problems)
    tested = sandbox.run_silver_tests(tests, bundle)
    if not tested.ok:
        return "Tests failed:\n" + tested.diagnosis()
    return ""


def tests_miss_a_dropped_record(tests: str, bundle: Path, work: Path) -> str:
    """Mutation check: the tests must fail on an output that lost a record. Returns the problem or ''."""
    mutated = mutated_bundle(bundle, work)
    if mutated is None:
        return ""
    result = sandbox.run_silver_tests(tests, mutated)
    if result.timed_out or result.returncode == 1:  # 1 = tests ran and failed, as they must
        return ""
    if result.ok:
        return ("The tests PASSED on an output from which one record had been removed (the record was in neither silver "
                "nor quarantine). Add a strict conservation test: every input record_ref appears exactly once in "
                "silver or quarantine.")
    return f"The tests could not run on the mutated output:\n{result.diagnosis(1500)}"


def _fail(ctx: SilverContext, res: EntityResult, reason: str, diagnosis: str) -> EntityResult:
    res.status, res.diagnosis = "failed", diagnosis
    res.approval_id = ctx.ops.create_approval_request(
        ctx.dsn, ctx.run_id, f"SILVER_{res.entity}", f"silver_generation_failed: {res.entity} ({reason})",
        [diagnosis[-1500:]],
        {"kind": "silver_generation_failed", "entity": res.entity, "heal_attempts": res.attempts,
         "version": res.version},
        ["retry generation after the diagnosis is reviewed", "review the generated tests (a test may be wrong)",
         "provide a hand-written transform", "skip this entity"])
    ctx.log("silver_generation_failed", {"entity": res.entity, "reason": reason, "attempts": res.attempts,
                                         "approval_id": res.approval_id}, "failed")
    return res


def run_entity(ctx: SilverContext, plan: Mapping[str, Any], inputs: Mapping[str, pa.Table],
               refs: Mapping[str, pa.Table]) -> EntityResult:
    """Produce silver and quarantine of one entity through the generate-test-heal loop (or the registry)."""
    entity = plan["entity"]
    res = EntityResult(entity, "failed", input_rows=sum(t.num_rows for t in inputs.values()))
    tally = _Tally()
    fp = plan_fingerprint(plan)
    llm_context = {"plan": plan, "profile": ctx.profile}
    run_ctx = {"run_id": ctx.run_id}
    final = {"silver": ctx.silver_dir / f"{entity}.parquet", "quarantine": ctx.quarantine_dir / f"{entity}.parquet"}
    for path in final.values():  # never leave a previous run's output behind
        path.unlink(missing_ok=True)
        path.parent.mkdir(parents=True, exist_ok=True)

    with tempfile.TemporaryDirectory(prefix="pipelineiq_silver_") as tmp:
        work = Path(tmp)
        bundle = sandbox.write_bundle(work / "bundle", dict(inputs), dict(refs), dict(plan), run_ctx)
        version: Version | None = ctx.registry.approved(fp)
        fresh = version is None  # newly generated code and tests (a registry hit was already checked once)
        reused = not fresh
        regenerations = 0
        diagnosis = ""
        try:
            if version is not None:
                code, tests = version.code, version.tests
                ctx.log("registry_reuse", {"entity": entity, "fingerprint": fp, "version": version.number}, "ok")
            else:
                code = _agent_run(ctx, SilverCodeGeneratorAgent, llm_context, tally).code
                ctx.log("generate_code", {"entity": entity, "fingerprint": fp}, "ok")
                tests = _agent_run(ctx, SilverTestGeneratorAgent, llm_context, tally).tests
                ctx.log("generate_tests", {"entity": entity}, "ok")
                version = ctx.registry.add(fp, code, tests, attempt=0, parent=None, table_id=entity, kind="silver",
                                           contract=SILVER_CONTRACT_VERSION)
            while True:
                diagnosis = evaluate(code, tests, bundle, plan, inputs)
                while diagnosis and res.attempts < MAX_HEAL:
                    res.attempts += 1
                    ctx.log("heal", {"entity": entity, "attempt": res.attempts, "diagnosis": diagnosis[:500]}, "retry")
                    code = _agent_run(ctx, SilverHealerAgent, {**llm_context, "code": code, "diagnosis": diagnosis,
                                                                "attempt": res.attempts}, tally).code
                    version = ctx.registry.add(fp, code, tests, attempt=res.attempts, parent=version.number if version
                                               else None, table_id=entity, kind="silver",
                                               contract=SILVER_CONTRACT_VERSION)
                    diagnosis = evaluate(code, tests, bundle, plan, inputs)
                weak = "" if diagnosis or not fresh else tests_miss_a_dropped_record(tests, bundle, work)
                if not weak:
                    break
                ctx.log("tests_too_weak", {"entity": entity, "regeneration": regenerations + 1}, "retry")
                if regenerations + 1 >= TEST_ATTEMPTS:
                    diagnosis = weak
                    res.tokens, res.llm_calls = tally.tokens, tally.calls
                    ctx.registry.set_status(version, "failed")
                    return _fail(ctx, res, "generated tests are too weak", weak)
                regenerations += 1
                tests = _agent_run(ctx, SilverTestGeneratorAgent, {**llm_context, "feedback": weak}, tally).tests
                version = ctx.registry.add(fp, code, tests, attempt=res.attempts, parent=version.number,
                                           table_id=entity, kind="silver", contract=SILVER_CONTRACT_VERSION)
        except AgentOutputError as exc:
            res.tokens, res.llm_calls = tally.tokens, tally.calls
            return _fail(ctx, res, "an agent could not produce valid output", str(exc))

        res.tokens, res.llm_calls = tally.tokens, tally.calls
        res.version = version.number if version else None
        if diagnosis:
            if version is not None:
                ctx.registry.set_status(version, "failed")
            return _fail(ctx, res, f"still failing after {res.attempts} heal attempts", diagnosis)
        ctx.registry.set_status(version, "tests_passed")
        for name, path in final.items():
            shutil.copyfile(bundle / f"{name}.parquet", path)
        res.silver_path, res.quarantine_path = final["silver"], final["quarantine"]
        res.silver_rows = pq.read_metadata(final["silver"]).num_rows
        res.quarantine_rows = pq.read_metadata(final["quarantine"]).num_rows
        res.status = "reused" if reused and res.attempts == 0 else "passed"
        ctx.log("silver_written", {"entity": entity, "silver_rows": res.silver_rows,
                                   "quarantine_rows": res.quarantine_rows, "version": res.version,
                                   "attempts": res.attempts, "llm_calls": res.llm_calls}, "ok")
    return res
