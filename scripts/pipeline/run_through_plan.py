"""Run a NEW run end to end up to the plan: landing + profile, Profiler agent, Planner agent (real LLM).

Usage: source scripts/env.sh && python scripts/pipeline/run_through_plan.py [dataset_dir]
Prints each stage's token usage and stops at the first failure. Afterwards review the decisions with
scripts/pipeline/show_spec.py and scripts/pipeline/approvals.py.
"""

from __future__ import annotations

import sys
from collections.abc import Callable
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from pipelineiq import ops_store  # noqa: E402
from pipelineiq.agents.planner_agent import run_planner_agent  # noqa: E402
from pipelineiq.agents.profiler_agent import run_profiler_agent  # noqa: E402
from pipelineiq.guarded_llm import GuardedLLM  # noqa: E402
from pipelineiq.landing import land_run, landed_files  # noqa: E402
from pipelineiq.llm import LLMClient  # noqa: E402
from pipelineiq.masking import MaskingGate  # noqa: E402
from pipelineiq.profiler import profile_run  # noqa: E402
from pipelineiq.settings import Settings, load_settings  # noqa: E402

DEFAULT_DATASET = "data/synthetic/utilities_smart_meter_v1"
RULE_PACK = "utilities_smart_meter"


def progress(info: dict) -> None:
    what = info.get("tool") or info["kind"]
    print(f"    step {info['step']:>2} {what:<20} {info['outcome']:<8} tokens={info['total_tokens']}", flush=True)


def stage(name: str, action: Callable[[], str]) -> bool:
    """Run one stage; print its summary line, or the failure (with debug transcript path) and return False."""
    print(f"[{name}]", flush=True)
    try:
        print(f"  {action()}")
    except Exception as exc:  # any stage failure stops the run; the message says what to look at
        print(f"  FAIL ({type(exc).__name__}): {exc}")
        if getattr(exc, "debug_path", None):
            print(f"  debug transcript: {exc.debug_path}")
        return False
    return True


def run_through_plan(settings: Settings, dataset: Path) -> int:
    state: dict = {}

    def landing() -> str:
        landing = land_run(dataset, settings, RULE_PACK)
        if not landing.checksums_ok:
            raise RuntimeError("checksum mismatch while landing")
        result = profile_run(landing, settings)
        state["run_id"] = landing.run_id
        return f"run {landing.run_id}: {len(landing.files)} files landed, profile {result.profile_path}; LLM tokens 0"

    def llm() -> GuardedLLM:
        gate = MaskingGate.from_rule_pack(settings.project_root / "rulepacks" / RULE_PACK,
                                          landed_files(settings, state["run_id"]))
        return GuardedLLM(LLMClient(), gate, state["run_id"], settings.ops_db_dsn, ops_store)

    def profiler() -> str:
        result = run_profiler_agent(llm(), settings, state["run_id"], on_step=progress)
        return (f"{len(result.output.column_roles)} roles, {len(result.output.findings)} findings, "
                f"{result.steps} steps; LLM tokens {result.tokens}")

    def planner() -> str:
        result = run_planner_agent(llm(), settings, state["run_id"], on_step=progress)
        state["planner"] = result
        pending = ", ".join(result.approval_ids) or "none"
        return (f"{len(result.spec.decisions)} decisions, approvals needed: {pending}, {result.steps} steps; "
                f"LLM tokens {result.tokens}\n  draft spec: {result.spec_path}")

    ok = stage("1 landing + profile", landing) and stage("2 profiler agent", profiler) and stage("3 planner agent", planner)
    if ok:
        print(f"\nNext: python scripts/pipeline/show_spec.py {state['run_id']}   then   "
              "python scripts/pipeline/approvals.py list --status pending")
    return 0 if ok else 1


def main(argv: list[str]) -> int:
    settings = load_settings()
    dataset = Path(argv[1]) if len(argv) > 1 else settings.project_root / DEFAULT_DATASET
    return run_through_plan(settings, dataset)


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
