import shutil
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from pipelineiq.landing import LandedFile, LandingResult
from pipelineiq.masking import MaskingGate
from pipelineiq.profiler import ProfileResult, profile_run
from pipelineiq.settings import Settings

FIXTURES = Path(__file__).parent / "fixtures"
TELECOM = FIXTURES / "telecom"
TELECOM_PACK = "telecom_min"


class FakeOps:
    """Records ops-store calls instead of touching Postgres."""

    def __init__(self) -> None:
        self.prompts: list[tuple[str, str, dict[str, int]]] = []
        self.trusted_flags: list[bool] = []
        self.actions: list[tuple[str, str, dict[str, Any], str]] = []
        self.approvals: dict[int, dict[str, Any]] = {}

    def log_prompt(self, dsn: str, run_id: str, agent: str, prompt_masked: str, counts: dict[str, int],
                   trusted_static: bool = False) -> int:
        self.prompts.append((agent, prompt_masked, dict(counts)))
        self.trusted_flags.append(trusted_static)
        return len(self.prompts)

    def log_agent_action(self, dsn: str, run_id: str, agent: str, action: str, detail: dict[str, Any],
                         outcome: str) -> int:
        self.actions.append((agent, action, dict(detail), outcome))
        return len(self.actions)


    def create_approval_request(self, dsn: str, run_id: str, decision_id: str, summary: str, evidence: list[Any],
                                proposed: dict[str, Any], alternatives: list[Any]) -> int:
        for row in self.approvals.values():
            if row["run_id"] == run_id and row["decision_id"] == decision_id:
                if row["status"] == "pending":
                    row.update(summary=summary, evidence=evidence, proposed=proposed, alternatives=alternatives)
                return row["id"]
        new_id = len(self.approvals) + 1
        self.approvals[new_id] = {
            "id": new_id, "run_id": run_id, "decision_id": decision_id, "summary": summary, "evidence": evidence,
            "proposed": proposed, "alternatives": alternatives, "status": "pending", "decided_by": None,
            "decided_at": None, "comment": None, "final_choice": None,
        }
        return new_id

    def withdraw_pending_approval(self, dsn: str, run_id: str, decision_id: str) -> bool:
        for key, row in list(self.approvals.items()):
            if row["run_id"] == run_id and row["decision_id"] == decision_id and row["status"] == "pending":
                del self.approvals[key]
                return True
        return False

    def list_approval_requests(self, dsn: str, run_id: str | None = None, status: str | None = None) -> list[dict[str, Any]]:
        return [r for r in self.approvals.values()
                if (run_id is None or r["run_id"] == run_id) and (status is None or r["status"] == status)]

    def get_approval_request(self, dsn: str, approval_id: int) -> dict[str, Any] | None:
        return self.approvals.get(approval_id)

    def decide_approval(self, dsn: str, approval_id: int, status: str, decided_by: str, comment: str | None,
                        final_choice: str | None = None) -> dict[str, Any]:
        row = self.approvals.get(approval_id)
        if row is None or row["status"] != "pending":
            raise ValueError(f"approval request {approval_id} does not exist or is already decided")
        row.update(status=status, decided_by=decided_by, comment=comment, final_choice=final_choice,
                   decided_at="2026-12-11T10:00:00")
        return row


@pytest.fixture(scope="session")
def telecom_gate() -> MaskingGate:
    return MaskingGate.from_rule_pack(
        FIXTURES / "rulepacks" / TELECOM_PACK, {"subscribers.csv": TELECOM / "subscribers.csv"}
    )


@pytest.fixture
def telecom_settings(tmp_path: Path) -> Settings:
    return Settings(project_root=FIXTURES, storage_root=tmp_path / "lake")


@pytest.fixture
def make_telecom_profile(
    tmp_path: Path, telecom_settings: Settings, telecom_gate: MaskingGate
) -> Callable[..., ProfileResult]:
    """Land the telecom fixture (plus optional extra CSV files) and profile it."""

    def build(extra_files: dict[str, str] | None = None) -> ProfileResult:
        run_dir = telecom_settings.storage_root / "landing" / "run_id=run_t"
        run_dir.mkdir(parents=True)
        for src in sorted(TELECOM.iterdir()):
            shutil.copyfile(src, run_dir / src.name)
        for name, text in (extra_files or {}).items():
            (run_dir / name).write_text(text, encoding="utf-8")
        files = tuple(
            LandedFile(p.name, "source", p, p, "x", p.stat().st_size, "x", True) for p in sorted(run_dir.iterdir())
        )
        landing = LandingResult("run_t", TELECOM_PACK, run_dir, files)
        return profile_run(landing, telecom_settings, telecom_gate)

    return build
