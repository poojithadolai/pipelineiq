"""Build the run report: ONE self-contained HTML file from the lake, the ops database and the reconciliation files.

Usage: source scripts/env.sh && python scripts/pipeline/build_run_report.py [run_id]
Without a run_id the latest LANDED run is used. Output: data/lake/report/run_id=<id>/report.html (inline CSS, no
external requests; open it in a browser or on a phone). No LLM, no answer key. Quarantine raw values and decision
texts are passed through the masking gate before they are written.
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from pipelineiq import ops_store  # noqa: E402
from pipelineiq.agents.profiler_agent import load_profile  # noqa: E402
from pipelineiq.landing import landed_files  # noqa: E402
from pipelineiq.masking import MaskingGate  # noqa: E402
from pipelineiq.report import write_report  # noqa: E402
from pipelineiq.runs import latest_landed_run  # noqa: E402
from pipelineiq.settings import load_settings  # noqa: E402


def main(argv: list[str]) -> int:
    settings = load_settings()
    run_id = argv[1] if len(argv) > 1 else latest_landed_run(settings)
    if run_id is None:
        print("FAIL: no landed run found; run scripts/pipeline/run_landing_and_profile.py first")
        return 1
    try:
        pack_dir = settings.project_root / "rulepacks" / load_profile(settings, run_id)["rule_pack"]
        gate = MaskingGate.from_rule_pack(pack_dir, landed_files(settings, run_id))
    except FileNotFoundError as exc:
        print(f"FAIL: {exc}")
        return 1

    def mask(text: str) -> str:
        return gate.mask_text(text).text or ""

    path = write_report(settings, ops_store, run_id, mask)
    print(f"report: {path}")
    print(f"open it: explorer.exe \"$(wslpath -w {path})\"")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
