"""Land the synthetic dataset and profile it (no LLM).

Usage: source scripts/env.sh && python scripts/pipeline/run_landing_and_profile.py [dataset_dir]
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from pipelineiq.landing import land_run  # noqa: E402
from pipelineiq.profiler import profile_run  # noqa: E402
from pipelineiq.settings import load_settings  # noqa: E402

DEFAULT_DATASET = "data/synthetic/utilities_smart_meter_v1"
RULE_PACK = "utilities_smart_meter"


def main(argv: list[str]) -> int:
    settings = load_settings()
    dataset = Path(argv[1]) if len(argv) > 1 else settings.project_root / DEFAULT_DATASET
    landing = land_run(dataset, settings, RULE_PACK)
    print(f"run_id: {landing.run_id}")
    print(f"files landed: {len(landing.files)}")
    for f in landing.files:
        print(f"  [{'OK' if f.checksum_ok else 'MISMATCH'}] {f.role:9} {f.file_name} sha256={f.sha256[:12]}... {f.size_bytes} bytes")
    print(f"checksums: {'all match manifest' if landing.checksums_ok else 'MISMATCH FOUND'}")
    if not landing.checksums_ok:
        return 1
    result = profile_run(landing, settings)
    print(f"profile: {result.profile_path}")
    print(f"masked entities: {result.masked_entities_total} {result.masked_entity_counts}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
