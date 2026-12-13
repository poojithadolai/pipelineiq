"""Schema-drift stage: compare a new run with the previous approved run and plan its spec by inheritance (no LLM).

Usage: source scripts/env.sh && python scripts/pipeline/run_drift.py [run_id]
Without a run_id the latest LANDED run is used. Needs the run's profile (run_landing_and_profile.py) and an earlier
approved run of the same rule pack. Writes data/lake/drift/run_id=<id>/drift_report.json and, when the tables still pair
up, the next spec (pipeline_spec.json, version N+1, with spec_diff.json). Unchanged decisions are inherited; ONE approval
request per changed table is opened; with no change that needs a human the approved spec is written at once.
Without an earlier approved run, or when a table appeared or vanished, it says so and the normal profiler agent and
planner are needed.
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from pipelineiq import ops_store  # noqa: E402
from pipelineiq.codegen.bronze import SpecNotApproved  # noqa: E402
from pipelineiq.drift_plan import plan_drift  # noqa: E402
from pipelineiq.runs import latest_landed_run  # noqa: E402
from pipelineiq.settings import load_settings  # noqa: E402


def main(argv: list[str]) -> int:
    settings = load_settings()
    run_id = argv[1] if len(argv) > 1 else latest_landed_run(settings)
    if run_id is None:
        print("FAIL: no landed run found; run scripts/pipeline/run_landing_and_profile.py first")
        return 1
    print(f"drift check for run {run_id}")
    try:
        outcome = plan_drift(settings, ops_store, run_id)
    except (FileNotFoundError, SpecNotApproved) as exc:
        print(f"FAIL: {exc}")
        return 1
    report = outcome.report
    print(f"mode: {outcome.mode}" + (f" (previous approved run {outcome.previous_run_id})" if outcome.previous_run_id else ""))
    if outcome.mode != "inherit":
        print("next: the normal profiler agent and planner (run_profiler_agent.py, run_planner.py)")
        return 0
    print(f"findings: {report['totals']['by_type'] or 'none'}")
    for t in report["tables"]:
        for f in t["findings"]:
            label = f"{f['from']} -> {f['to']} score {f['score']}" if f["type"] == "COLUMN_RENAMED_CANDIDATE" else \
                f.get("column") or f"{f.get('from')} -> {f.get('to')}"
            print(f"  {t['current']['table']:<14} {f['type']:<26} {label}" + ("  [needs approval]" if f["requires_approval"] else ""))
    if outcome.finalized:
        print(f"nothing needs a human: spec inherited and approved: {outcome.finalized}")
    else:
        print(f"approval requests (one per changed table): {outcome.approval_ids}")
        print(f"next: python scripts/pipeline/approvals.py list --run {run_id} --status pending")
        for decision_id, approval_id in outcome.approval_ids.items():
            print(f"      python scripts/pipeline/approvals.py show {approval_id}   # {decision_id}")
            print(f"      python scripts/pipeline/approvals.py approve {approval_id}")
        print(f"      python scripts/pipeline/approvals.py finalize {run_id}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
