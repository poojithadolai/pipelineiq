"""Build Gold for a run from its approved spec, green Bronze and green Silver: generate, test, heal, then run.

Usage: source scripts/env.sh && python scripts/pipeline/run_gold.py [run_id]
Without a run_id the latest LANDED run is used (never an older one). Needs the run's approved spec, a green Bronze
reconciliation (run_bronze.py) and a green Silver reconciliation (run_silver.py). The LLM (Vault) is only contacted
when a Gold output has no approved generated transform in the registry; a second run makes zero LLM calls.
Outputs: data/lake/gold/run_id=<id>/<output>.parquet (one per output of the rule pack's gold section) and
data/lake/gold/run_id=<id>/reconciliation.json.
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from pipelineiq import ops_store  # noqa: E402
from pipelineiq.agents.profiler_agent import load_profile  # noqa: E402
from pipelineiq.codegen.bronze import SpecNotApproved  # noqa: E402
from pipelineiq.codegen.gold import GoldReconciliationError, SilverNotReconciled, run_gold  # noqa: E402
from pipelineiq.codegen.gold_plan import GoldPlanError  # noqa: E402
from pipelineiq.codegen.silver import BronzeNotReconciled  # noqa: E402
from pipelineiq.codegen.silver_loop import EntityResult  # noqa: E402
from pipelineiq.guarded_llm import GuardedLLM  # noqa: E402
from pipelineiq.landing import landed_files  # noqa: E402
from pipelineiq.llm import LLMClient  # noqa: E402
from pipelineiq.masking import MaskingGate  # noqa: E402
from pipelineiq.runs import latest_landed_run  # noqa: E402
from pipelineiq.settings import load_settings  # noqa: E402


def progress(info: dict) -> None:
    what = info.get("tool") or info["kind"]
    print(f"      step {info['step']:>2} {what:<16} {info['outcome']:<8} tokens={info['total_tokens']}", flush=True)


def output_line(r: EntityResult) -> None:
    print(f"  {r.entity:<20} {r.status:<8} heals={r.attempts} rows={r.output_rows.get('gold', 0)} tokens={r.tokens}",
          flush=True)


def main(argv: list[str]) -> int:
    settings = load_settings()
    run_id = argv[1] if len(argv) > 1 else latest_landed_run(settings)
    if run_id is None:
        print("FAIL: no landed run found; run scripts/pipeline/run_landing_and_profile.py first")
        return 1
    print(f"gold for run {run_id}")

    def make_llm() -> GuardedLLM:
        pack_dir = settings.project_root / "rulepacks" / load_profile(settings, run_id)["rule_pack"]
        gate = MaskingGate.from_rule_pack(pack_dir, landed_files(settings, run_id))
        return GuardedLLM(LLMClient(), gate, run_id, settings.ops_db_dsn, ops_store)

    try:
        result = run_gold(settings, run_id, make_llm, ops_store, on_step=progress, on_output=output_line)
    except (SpecNotApproved, BronzeNotReconciled, SilverNotReconciled, GoldPlanError, FileNotFoundError,
            GoldReconciliationError) as exc:
        print(f"FAIL: {exc}")
        return 1
    rec = result.reconciliation
    print(f"\n{'output':<20} {'status':<8} heals rows   tokens")
    for r in result.outputs:
        print(f"{r.entity:<20} {r.status:<8} {r.attempts:<5} {r.output_rows.get('gold', 0):<6} {r.tokens}")
        if r.status == "failed":
            print(f"     {'approval request #' + str(r.approval_id) + ': ' if r.approval_id else ''}"
                  f"{(r.diagnosis.splitlines() or [''])[0][:100]}")
    print(f"\nLLM calls: {result.llm_calls}  tokens: {result.tokens}")
    print(f"reconciliation: {rec['status']}  period {' to '.join(rec['period'])}  slots expected {rec['expected_slots']} "
          f"= present {rec['present_slots']} + missing {rec['missing_slots']}  ({result.reconciliation_path})")
    print(f"silver total {rec['silver_total']:.6f} (on the grid {rec['silver_total_on_grid']:.6f}, "
          f"{rec['silver_rows_outside_grid']} rows outside the grid)")
    for name, entry in rec["outputs"].items():
        detail = {k: v for k, v in entry.items() if k not in ("generation",)}
        print(f"  {name}: {detail}")
    for problem in rec["problems"]:
        print(f"  PROBLEM: {problem}")
    if not result.ok:
        print("Next: python scripts/pipeline/approvals.py list --status pending")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
