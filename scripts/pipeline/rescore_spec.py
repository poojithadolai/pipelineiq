"""Re-derive decision tiers and approval requirements of a saved spec after a policy change (no LLM).

Usage: source scripts/env.sh && python scripts/pipeline/rescore_spec.py [run_id]
Without a run_id the latest LANDED run is used. Decided approval requests are kept; pending ones that no longer need
a human are withdrawn; an existing approved spec is rewritten when every required decision is approved.
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from pipelineiq import ops_store  # noqa: E402
from pipelineiq.rescore import rescore_spec  # noqa: E402
from pipelineiq.runs import latest_landed_run  # noqa: E402
from pipelineiq.settings import load_settings  # noqa: E402


def main(argv: list[str]) -> int:
    settings = load_settings()
    run_id = argv[1] if len(argv) > 1 else latest_landed_run(settings)
    if run_id is None:
        print("FAIL: no landed run found")
        return 1
    try:
        report = rescore_spec(settings, run_id, ops_store)
    except FileNotFoundError as exc:
        print(f"FAIL: {exc}; run scripts/pipeline/run_planner.py first")
        return 1
    print(f"run {run_id}: decisions that need a human under the current policy ({len(report.required)}):")
    for r in report.required:
        print(f"  {r['id']} {r['kind']:<20} {r['tier']:<6} request={r['request']:<9} {r['summary'][:70]}")
    print(f"now auto-accepted: {', '.join(report.now_auto) or 'none'}")
    print(f"withdrawn pending requests: {', '.join(report.withdrawn) or 'none'}; newly opened: {', '.join(report.opened) or 'none'}")
    print(f"still pending: {', '.join(report.pending) or 'none'}")
    if report.approved_spec:
        print(f"approved spec rewritten: {report.approved_spec}")
    elif report.stale_approved_spec:
        print("WARNING: an approved spec exists but required decisions are pending; decide them, then run "
              f"approvals.py finalize {run_id}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
