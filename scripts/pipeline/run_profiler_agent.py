"""Run the Profiler agent on a profiled run (real LLM; Vault must be running).

Usage: source scripts/env.sh && python scripts/pipeline/run_profiler_agent.py [run_id]
Without a run_id the latest profiled run is used.
"""

from __future__ import annotations

import sys
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from pipelineiq import ops_store  # noqa: E402
from pipelineiq.agents.profiler_agent import load_profile, run_profiler_agent  # noqa: E402
from pipelineiq.credentials import CredentialsError  # noqa: E402
from pipelineiq.guarded_llm import AgentOutputError, GuardedLLM  # noqa: E402
from pipelineiq.landing import landed_files  # noqa: E402
from pipelineiq.llm import LLMClient, LLMError  # noqa: E402
from pipelineiq.masking import MaskingGate  # noqa: E402
from pipelineiq.settings import load_settings  # noqa: E402


def latest_run_id(profile_root: Path) -> str:
    runs = sorted(p.name.removeprefix("run_id=") for p in profile_root.glob("run_id=*") if (p / "profile.json").is_file())
    if not runs:
        raise FileNotFoundError(f"no profiles found under {profile_root}")
    return runs[-1]


def progress(info: dict) -> None:
    what = info.get("tool") or info["kind"]
    args = (info.get("args") or "")[:60]
    print(f"  step {info['step']:>2} {what:<20} {args:<60} {info['outcome']:<8} tokens={info['total_tokens']}", flush=True)


def main(argv: list[str]) -> int:
    settings = load_settings()
    try:
        run_id = argv[1] if len(argv) > 1 else latest_run_id(settings.storage_root / "profile")
        profile = load_profile(settings, run_id)
        gate = MaskingGate.from_rule_pack(
            settings.project_root / "rulepacks" / profile["rule_pack"], landed_files(settings, run_id)
        )
        llm = GuardedLLM(LLMClient(), gate, run_id, settings.ops_db_dsn, ops_store)
        result = run_profiler_agent(llm, settings, run_id, on_step=progress)
    except (FileNotFoundError, CredentialsError, LLMError, AgentOutputError) as exc:
        print(f"FAIL: {exc}")
        if getattr(exc, "debug_path", None):
            print(f"debug transcript: {exc.debug_path}")
        return 1

    print(f"run_id: {run_id}")
    print(f"steps used: {result.steps}  tokens: {result.tokens}")
    print(f"findings file: {result.findings_path}")
    print(f"\ncolumn roles ({len(result.output.column_roles)}):")
    for r in result.resolved["column_roles"]:
        print(f"  {r['source_file'][:28]:28} {r['table'][:14]:14} {r['column'][:26]:26} {r['inferred_role']}")
    counts = Counter(f.issue_type.value for f in result.output.findings)
    print(f"\nfindings by issue_type: {dict(sorted(counts.items()))}")
    print(f"dismissed signals: {len(result.output.dismissed_signals)}")
    print(f"\nfindings ({len(result.output.findings)}):")
    for f in result.resolved["findings"]:
        target = f"{f['table']}.{f['column']}" if f["column"] else f["table"]
        print(f"  [{f['severity']:6}] {f['issue_type']:22} {f['source_file'][:26]:26} {target}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
