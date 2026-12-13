"""The Gold stage of the shared generate-test-heal loop: Gold agents, static check, sandbox, platform gates, tests."""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from pipelineiq.agents.gold_agents import GoldCodeGeneratorAgent, GoldHealerAgent, GoldTestGeneratorAgent
from pipelineiq.codegen import sandbox
from pipelineiq.codegen.gold_contract import GOLD_CONTRACT_VERSION
from pipelineiq.codegen.gold_gates import determinism_problems, mutated_bundle, output_problems
from pipelineiq.codegen.gold_plan import gold_fingerprint
from pipelineiq.codegen.silver_loop import Stage
from pipelineiq.codegen.static_check import check_code


def evaluate(code: str, tests: str, bundle: Path, plan: Mapping[str, Any], inputs: Mapping[str, pa.Table]) -> str:
    """Empty when static check, both runs, platform gates and generated tests all pass; else the diagnosis."""
    violations = check_code(code, gold=True)
    if violations:
        return "Static check violations:\n" + "\n".join(str(v) for v in violations)
    for suffix in ("", "_rerun"):
        run = sandbox.run_gold_transform(code, bundle, suffix)
        if not run.ok:
            return "Transform failed in the sandbox:\n" + run.diagnosis()
    gold = pq.read_table(bundle / "gold.parquet")
    problems = output_problems(plan, inputs, gold) + determinism_problems(gold, pq.read_table(bundle / "gold_rerun.parquet"))
    if problems:
        return "Platform gate failures:\n" + "\n".join(f"- {p}" for p in problems)
    tested = sandbox.run_gold_tests(tests, bundle)
    if not tested.ok:
        return "Tests failed:\n" + tested.diagnosis()
    return ""


def tests_miss_a_dropped_row(tests: str, bundle: Path, work: Path) -> str:
    """Mutation check: the tests must fail on an output that lost a row. Returns the problem or ''."""
    mutated = mutated_bundle(bundle, work)
    if mutated is None:
        return ""
    result = sandbox.run_gold_tests(tests, mutated)
    if result.timed_out or result.returncode == 1:  # 1 = tests ran and failed, as they must
        return ""
    if result.ok:
        return ("The tests PASSED on an output from which one row had been removed. Add a strict grid test: the rows "
                "must be exactly those the contract defines for every key (recomputed from the inputs).")
    return f"The tests could not run on the mutated output:\n{result.diagnosis(1500)}"


GOLD_STAGE = Stage("gold", "GOLD", GoldCodeGeneratorAgent, GoldTestGeneratorAgent, GoldHealerAgent,
                   GOLD_CONTRACT_VERSION, ("gold",), gold_fingerprint, evaluate, tests_miss_a_dropped_row,
                   bundle_refs=False)
