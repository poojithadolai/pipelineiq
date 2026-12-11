"""Run discovery: which runs exist on disk."""

from __future__ import annotations

from pipelineiq.settings import Settings


def landed_runs(settings: Settings) -> list[str]:
    """Landed run ids, oldest first (run ids sort chronologically)."""
    root = settings.storage_root / "landing"
    return sorted(p.name.removeprefix("run_id=") for p in root.glob("run_id=*") if p.is_dir())


def latest_landed_run(settings: Settings) -> str | None:
    runs = landed_runs(settings)
    return runs[-1] if runs else None
