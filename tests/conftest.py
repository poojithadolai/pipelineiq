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
        self.actions: list[tuple[str, str, dict[str, Any], str]] = []

    def log_prompt(self, dsn: str, run_id: str, agent: str, prompt_masked: str, counts: dict[str, int]) -> int:
        self.prompts.append((agent, prompt_masked, dict(counts)))
        return len(self.prompts)

    def log_agent_action(self, dsn: str, run_id: str, agent: str, action: str, detail: dict[str, Any],
                         outcome: str) -> int:
        self.actions.append((agent, action, dict(detail), outcome))
        return len(self.actions)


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
