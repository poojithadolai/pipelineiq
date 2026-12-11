"""Run the Profiler agent on a profiled run (real LLM; Vault must be running).

Usage: source scripts/env.sh && python scripts/pipeline/run_profiler_agent.py [run_id]
Without a run_id the latest profiled run is used.
"""

from __future__ import annotations

import sys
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


def main(argv: list[str]) -> int:
    settings = load_settings()
    try:
        run_id = argv[1] if len(argv) > 1 else latest_run_id(settings.storage_root / "profile")
        profile = load_profile(settings, run_id)
        gate = MaskingGate.from_rule_pack(
            settings.project_root / "rulepacks" / profile["rule_pack"], landed_files(settings, run_id)
        )
        llm = GuardedLLM(LLMClient(), gate, run_id, settings.ops_db_dsn, ops_store)
        result = run_profiler_agent(llm, settings, run_id)
    except (FileNotFoundError, CredentialsError, LLMError, AgentOutputError) as exc:
        print(f"FAIL: {exc}")
        return 1

    print(f"run_id: {run_id}  tokens: {result.tokens}  findings file: {result.findings_path}")
    print(f"\ncolumn roles ({len(result.output.column_roles)}):")
    for r in result.output.column_roles:
        print(f"  {r.source_file[:28]:28} {r.table[:14]:14} {r.column[:26]:26} {r.inferred_role.value}")
    print(f"\nfindings ({len(result.output.findings)}):")
    for f in result.output.findings:
        target = f"{f.table}.{f.column}" if f.column else f.table
        print(f"  [{f.severity.value:6}] {f.issue_type.value:22} {f.source_file[:26]:26} {target}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
