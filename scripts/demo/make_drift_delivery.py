"""Create a demo "new delivery" with schema drift, from the files LANDED by an earlier run.

Usage: source scripts/env.sh && python scripts/demo/make_drift_delivery.py [run_id] [output_dir]
Defaults: the latest landed run, data/demo/drift_delivery (never inside data/synthetic; no answer key is read).

The first landed CSV extract keeps its rows and values but gets three schema changes (deterministic):
  - a column renamed   (``DateTime`` -> ``ReadingTime``)
  - the value column's header changed (``KWH`` -> ``kwh_reading``)
  - an extra column ``Quality`` appended (``E`` on every 50th row, empty elsewhere)
Every other landed file is copied unchanged. File roles (source/reference) come from the ops database. The folder gets
its own ``dataset_manifest.json`` so it can be landed like any dataset:
  python scripts/pipeline/run_landing_and_profile.py data/demo/drift_delivery
Change the three renames below (RENAMES, EXTRA_COLUMN) to demo other drift.
"""

from __future__ import annotations

import csv
import hashlib
import json
import shutil
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from pipelineiq import ops_store  # noqa: E402
from pipelineiq.landing import landed_files  # noqa: E402
from pipelineiq.runs import latest_landed_run  # noqa: E402
from pipelineiq.settings import load_settings  # noqa: E402

RENAMES = {"DateTime": "ReadingTime", "KWH": "kwh_reading"}
EXTRA_COLUMN, EXTRA_VALUE, EXTRA_EVERY = "Quality", "E", 50
ROLE_DIRECTORIES = {"source": "source_extracts", "reference": "reference_data"}


def drift_csv(source: Path, target: Path) -> dict[str, int]:
    """Write ``target`` with the renamed headers and the extra column; values and row order are untouched."""
    raw = source.read_bytes()
    newline = "\r\n" if b"\r\n" in raw[:4096] else "\n"
    with source.open(encoding="utf-8", newline="") as src, target.open("w", encoding="utf-8", newline="") as dst:
        reader, writer = csv.reader(src), csv.writer(dst, lineterminator=newline)
        header = next(reader)
        writer.writerow([RENAMES.get(h, h) for h in header] + [EXTRA_COLUMN])
        rows = 0
        for i, row in enumerate(reader, start=1):
            writer.writerow([*row, EXTRA_VALUE if i % EXTRA_EVERY == 0 else ""])
            rows += 1
    return {"rows": rows}


def build_delivery(run_id: str, out: Path, settings, ops=ops_store) -> dict[str, str]:
    files = landed_files(settings, run_id)
    roles = {r["file_name"]: r["role"] for r in ops.list_source_files(settings.ops_db_dsn, run_id)}
    first_csv = next((n for n in files if n.endswith(".csv") and roles.get(n) == "source"), None)
    if first_csv is None:
        raise SystemExit(f"run {run_id} has no landed CSV source extract to change")
    if out.exists():
        shutil.rmtree(out)
    manifest: dict[str, dict[str, object]] = {}
    for name, path in files.items():
        folder = out / ROLE_DIRECTORIES[roles.get(name, "source")]
        folder.mkdir(parents=True, exist_ok=True)
        target = folder / name
        if name == first_csv:
            drift_csv(path, target)
        else:
            shutil.copyfile(path, target)
        manifest[f"{folder.name}/{name}"] = {"sha256": hashlib.sha256(target.read_bytes()).hexdigest(),
                                             "bytes": target.stat().st_size}
    (out / "dataset_manifest.json").write_text(json.dumps({"dataset": out.name, "files": manifest}, indent=2), encoding="utf-8")
    return {"changed_file": first_csv, "files": str(len(files))}


def main(argv: list[str]) -> int:
    settings = load_settings()
    run_id = argv[1] if len(argv) > 1 else latest_landed_run(settings)
    if run_id is None:
        print("FAIL: no landed run found; run scripts/pipeline/run_landing_and_profile.py first")
        return 1
    out = Path(argv[2]) if len(argv) > 2 else settings.project_root / "data" / "demo" / "drift_delivery"
    if "synthetic" in out.parts:
        print("FAIL: the demo delivery must never be written inside data/synthetic")
        return 1
    info = build_delivery(run_id, out, settings)
    print(f"demo delivery written to {out} (from landed run {run_id}; {info['files']} files)")
    print(f"changed: {info['changed_file']}: {', '.join(f'{a} -> {b}' for a, b in RENAMES.items())}, + column {EXTRA_COLUMN}")
    print(f"land it with: python scripts/pipeline/run_landing_and_profile.py {out.relative_to(settings.project_root)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
