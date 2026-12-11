"""Print a pipeline spec compactly: per source the mappings, transformations and rule bindings (names resolved).

Usage: source scripts/env.sh && python scripts/pipeline/show_spec.py [run_id] [--approved]
Without a run_id the latest LANDED run is used (never an older one). The run shown is always printed.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from pipelineiq.agents.planner_agent import spec_path  # noqa: E402
from pipelineiq.runs import latest_landed_run  # noqa: E402
from pipelineiq.settings import load_settings  # noqa: E402


def transform_text(t: dict[str, Any]) -> str:
    extra = {
        "parse_datetime": f" {t.get('format')}", "shift_interval": f" {t.get('minutes'):+d} min" if t.get("minutes") else "",
        "unit_convert": f" x{t.get('factor')} (unit from {t.get('unit_source_column') or 'none'})",
        "rename_variant": f" -> {t.get('canonical_column')}", "flag": f" {t.get('reason_code')}",
    }.get(t["op"], "")
    decision = f" [{t['decision_id']}]" if t.get("decision_id") else ""
    return f"{t['op']}({t.get('column', t['column_id'])}){extra}{decision}"


def render(doc: dict[str, Any]) -> str:
    lines = [f"run {doc['run_id']}  pack {doc['rule_pack']}  targets: {', '.join(doc['targets'])}"]
    for s in doc["sources"]:
        lines.append(f"\n{s['table_id']} {s['source_file']}/{s['table']} -> {s['entity'] or '(unused)'}")
        for m in s["mappings"]:
            lines.append(f"  map  {m['column_id']} {m.get('column', ''):<24} -> {m['field']}")
        if s["absent_fields"]:
            lines.append(f"  absent: {', '.join(s['absent_fields'])}")
        for t in s["transformations"]:
            lines.append(f"  do   {transform_text(t)}")
    lines.append("\nrule bindings")
    for b in doc["rule_bindings"]:
        cols = "; ".join(f"{f} <- {', '.join(names)}" for f, names in b["column_names"].items())
        params = f"  params={json.dumps(b['parameters'])}" if b["parameters"] else ""
        lines.append(f"  {b['rule_id']}: {cols}{params}")
    lines.append("\ndecisions")
    for d in doc["decisions"]:
        cov = f"{d['coverage']:.0%}" if d.get("coverage") is not None else "-"
        need = "APPROVAL" if d["approval_required"] else "auto"
        lines.append(f"  {d['id']} {d['kind']:<20} {d['tier']:<6} {d['evidence_kind']:<22} cov={cov:<5} {need:<8} {d['status']}")
    return "\n".join(lines)


def main(argv: list[str]) -> int:
    settings = load_settings()
    approved = "--approved" in argv
    args = [a for a in argv[1:] if not a.startswith("--")]
    run_id = args[0] if args else latest_landed_run(settings)
    if run_id is None:
        print("FAIL: no landed run found")
        return 1
    path = spec_path(settings, run_id, approved)
    if not path.is_file():
        print(f"FAIL: run {run_id} has no {'approved' if approved else 'draft'} spec ({path.name}); "
              "run scripts/pipeline/run_planner.py" + (" and approvals.py finalize" if approved else ""))
        return 1
    print(f"showing run {run_id}{'' if args else ' (latest landed run)'}: {path}")
    print(render(json.loads(path.read_text(encoding="utf-8"))))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
