"""Evaluate a run's Silver and quarantine against the dataset's answer key (record level, by record_ref).

Usage: source scripts/env.sh && python scripts/pipeline/run_evaluation.py run_20261211T103216Z [--config config/evaluation/x.yaml]
Only this script and src/pipelineiq/evaluation/evaluator.py may read data/synthetic/<dataset>/ground_truth/.
Outputs (for people only, never given to an agent): data/lake/eval/run_id=<id>/evaluation.json and evaluation.md.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from pipelineiq.evaluation.evaluator import run_evaluation  # noqa: E402
from pipelineiq.settings import load_settings  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("run_id")
    parser.add_argument("--config", type=Path, default=None, help="evaluation config (default: the one for the run's rule pack)")
    args = parser.parse_args()
    result, json_path, md_path = run_evaluation(load_settings(), args.run_id, args.config)
    h = result["headline"]
    print(f"records {h['records']}: status accuracy {h['status_accuracy']}, label accuracy {h['label_accuracy']}, "
          f"mismatches {h['classification_mismatches']}")
    print(f"value match {h['value_match_rate']}, timestamp match {h['timestamp_match_rate']}, "
          f"PII spans leaked {h['pii_spans_leaked']}")
    for flag, s in result["flags"]["per_flag"].items():
        print(f"flag {flag}: expected {s['expected']} actual {s['actual']} (fp {s.get('fp', 0)}, fn {s.get('fn', 0)})")
    print(f"wrote {json_path}\nwrote {md_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
