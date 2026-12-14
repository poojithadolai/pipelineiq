"""Compare two runs that processed the same data under different schemas, from lake outputs only (no LLM, no answer key).

Usage: python scripts/pipeline/compare_runs.py BASELINE_RUN_ID CANDIDATE_RUN_ID
Writes data/lake/report/run_id=<candidate>/equivalence.json. Exit 0 = EQUIVALENT, 1 = DIFFERENT.
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from pipelineiq.equivalence import compare_runs, write_equivalence  # noqa: E402
from pipelineiq.settings import load_settings  # noqa: E402


def main(argv: list[str]) -> int:
    if len(argv) != 3:
        print(__doc__)
        return 2
    settings = load_settings()
    result = compare_runs(settings, argv[1], argv[2])
    path = write_equivalence(settings, result)
    print(f"{'layer':<11}{'entity':<18}{'baseline':>9}{'candidate':>10}  differences")
    for r in result["rows"]:
        print(f"{r['layer']:<11}{r['entity']:<18}{r['baseline_rows']!s:>9}{r['candidate_rows']!s:>10}  {r['differences']}")
    for d in result["dropped_columns"]:
        print(f"dropped on purpose: {d['summary']} ({d['reason']})")
    print(f"{result['verdict']} ({result['difference_count']} differences) -> {path}")
    for d in result["differences"]:
        print("  -", d)
    return 0 if result["verdict"] == "EQUIVALENT" else 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
