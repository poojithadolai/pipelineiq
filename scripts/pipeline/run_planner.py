"""Run the Planner agent on a profiled and analysed run (real LLM; Vault must be running).

Usage: source scripts/env.sh && python scripts/pipeline/run_planner.py [run_id]
Without a run_id the latest LANDED run is used (never an older one). Needs findings from run_profiler_agent.py.
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from pipelineiq import ops_store  # noqa: E402
from pipelineiq.agents.planner_agent import run_planner_agent  # noqa: E402
from pipelineiq.agents.profiler_agent import load_profile  # noqa: E402
from pipelineiq.credentials import CredentialsError  # noqa: E402
from pipelineiq.guarded_llm import AgentOutputError, GuardedLLM  # noqa: E402
from pipelineiq.landing import landed_files  # noqa: E402
from pipelineiq.llm import LLMClient, LLMError  # noqa: E402
from pipelineiq.masking import MaskingGate  # noqa: E402
from pipelineiq.runs import latest_landed_run  # noqa: E402
from pipelineiq.settings import load_settings  # noqa: E402


def progress(info: dict) -> None:
    what = info.get("tool") or info["kind"]
    args = (info.get("args") or "")[:60]
    print(f"  step {info['step']:>2} {what:<20} {args:<60} {info['outcome']:<8} tokens={info['total_tokens']}", flush=True)


def main(argv: list[str]) -> int:
    settings = load_settings()
    try:
        run_id = argv[1] if len(argv) > 1 else latest_landed_run(settings)
        if run_id is None:
            print("FAIL: no landed run found; run scripts/pipeline/run_landing_and_profile.py first")
            return 1
        if not (settings.storage_root / "findings" / f"run_id={run_id}" / "findings.json").is_file():
            print(f"FAIL: run {run_id} has no findings.json; run scripts/pipeline/run_profiler_agent.py first")
            return 1
        print(f"planning run {run_id}")
        profile = load_profile(settings, run_id)
        gate = MaskingGate.from_rule_pack(
            settings.project_root / "rulepacks" / profile["rule_pack"], landed_files(settings, run_id)
        )
        llm = GuardedLLM(LLMClient(), gate, run_id, settings.ops_db_dsn, ops_store)
        result = run_planner_agent(llm, settings, run_id, on_step=progress)
    except (FileNotFoundError, CredentialsError, LLMError, AgentOutputError) as exc:
        print(f"FAIL: {exc}")
        if getattr(exc, "debug_path", None):
            print(f"debug transcript: {exc.debug_path}")
        return 1

    spec = result.spec
    print(f"run_id: {run_id}  steps: {result.steps}  tokens: {result.tokens}")
    print(f"draft spec: {result.spec_path}")
    print(f"\ndecisions ({len(spec.decisions)}):")
    for d in spec.decisions:
        need = f"APPROVAL #{result.approval_ids[d.id]}" if d.approval_required else "auto"
        cov = f"{d.coverage:.0%}" if d.coverage is not None else "-"
        print(f"  {d.id} {d.kind.value:<20} {d.tier.value:<6} {d.evidence_kind.value:<22} coverage={cov:<5} {need}")
        print(f"      {d.summary}\n      chosen: {d.chosen}")
        for i, alt in enumerate(d.alternatives, 1):
            print(f"      alternative {i}: {alt}")
        print(f"      why: {'; '.join(d.reasons)}")
    if result.approval_ids:
        print("\nNext: python scripts/pipeline/approvals.py list --status pending")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
