"""Build Silver and quarantine for a run from its APPROVED spec and its green Bronze: generate, test, heal, then run.

Usage: source scripts/env.sh && python scripts/pipeline/run_silver.py [run_id]
Without a run_id the latest LANDED run is used (never an older one). Needs the run's approved spec and a green Bronze
reconciliation (scripts/pipeline/run_bronze.py). The LLM (Vault) is only contacted when an entity has no approved
generated transform in the registry; a second run on the same run makes zero LLM calls.
Outputs: data/lake/silver/run_id=<id>/<entity>.parquet (+ reconciliation.json) and
data/lake/quarantine/run_id=<id>/<entity>.parquet.
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from pipelineiq import ops_store  # noqa: E402
from pipelineiq.agents.profiler_agent import load_profile  # noqa: E402
from pipelineiq.codegen.silver import (  # noqa: E402
    BronzeNotReconciled,
    ConservationError,
    PlanError,
    SpecNotApproved,
    run_silver,
)
from pipelineiq.codegen.silver_loop import EntityResult  # noqa: E402
from pipelineiq.guarded_llm import GuardedLLM  # noqa: E402
from pipelineiq.landing import landed_files  # noqa: E402
from pipelineiq.llm import LLMClient  # noqa: E402
from pipelineiq.masking import MaskingGate  # noqa: E402
from pipelineiq.runs import latest_landed_run  # noqa: E402
from pipelineiq.settings import load_settings  # noqa: E402


def progress(info: dict) -> None:
    what = info.get("tool") or info["kind"]
    print(f"      step {info['step']:>2} {what:<14} {info['outcome']:<8} tokens={info['total_tokens']}", flush=True)


def entity_line(r: EntityResult) -> None:
    print(f"  {r.entity:<16} {r.status:<8} heals={r.attempts} silver={r.silver_rows} quarantine={r.quarantine_rows} "
          f"tokens={r.tokens}", flush=True)


def main(argv: list[str]) -> int:
    settings = load_settings()
    run_id = argv[1] if len(argv) > 1 else latest_landed_run(settings)
    if run_id is None:
        print("FAIL: no landed run found; run scripts/pipeline/run_landing_and_profile.py first")
        return 1
    print(f"silver for run {run_id}")

    def rule_pack_dir() -> Path:
        return settings.project_root / "rulepacks" / load_profile(settings, run_id)["rule_pack"]

    def make_gate() -> MaskingGate:
        return MaskingGate.from_rule_pack(rule_pack_dir(), landed_files(settings, run_id))

    def make_llm() -> GuardedLLM:
        return GuardedLLM(LLMClient(), make_gate(), run_id, settings.ops_db_dsn, ops_store)

    try:
        result = run_silver(settings, run_id, make_llm, make_gate, ops_store, on_step=progress, on_entity=entity_line)
    except (SpecNotApproved, BronzeNotReconciled, PlanError, FileNotFoundError) as exc:
        print(f"FAIL: {exc}")
        return 1
    except ConservationError as exc:
        print(f"FAIL: {exc}")
        return 1
    print(f"\n{'entity':<16} {'status':<8} heals bronze silver quarantine tokens")
    for e in result.reconciliation["entities"]:
        r = next(x for x in result.entities if x.entity == e["entity"])
        print(f"{e['entity']:<16} {r.status:<8} {r.attempts:<5} {e.get('bronze_rows', '-'):<6} {e.get('silver_rows', '-'):<6} "
              f"{e.get('quarantine_rows', '-'):<10} {r.tokens}")
        if r.status in ("failed", "skipped"):
            print(f"     {'approval request #' + str(r.approval_id) + ': ' if r.approval_id else ''}"
                  f"{(r.diagnosis.splitlines() or [''])[0][:100]}")
    rec = result.reconciliation
    print(f"\nLLM calls: {result.llm_calls}  tokens: {result.tokens}")
    print(f"reconciliation: {rec['status']}  bronze {rec['total_bronze_rows']} = silver {rec['total_silver_rows']} + "
          f"quarantine {rec['total_quarantine_rows']}  ({result.reconciliation_path})")
    print("reason codes:", rec["reason_codes"])
    print("flags:", rec["flags"])
    if not result.ok:
        print("Next: python scripts/pipeline/approvals.py list --status pending")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
