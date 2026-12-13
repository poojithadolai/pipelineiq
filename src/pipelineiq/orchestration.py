"""Orchestration helpers shared by the Airflow DAG and its tests: run scripts, read stage state, gate on approvals.

No pipeline logic lives here: every stage is an existing script under ``scripts/pipeline``. This module only runs a
script with the run id, reports whether the human approval gate is open, and tells the human what to type.
"""

from __future__ import annotations

import json
import re
import subprocess
import sys
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from pipelineiq.settings import Settings

SCRIPTS_DIR = Path("scripts") / "pipeline"
APPROVED_SPEC = "pipeline_spec.approved.json"
DRAFT_SPEC = "pipeline_spec.json"
FINDINGS = "findings.json"
RUN_ID_LINE = re.compile(r"^run_id:\s*(\S+)\s*$", re.MULTILINE)


class StageFailed(RuntimeError):
    """A stage script exited with a non-zero status."""


def run_script(settings: Settings, script: str, *args: str, emit: Callable[[str], None] = print) -> str:
    """Run ``scripts/pipeline/<script>`` in this interpreter, stream its output, raise ``StageFailed`` on failure."""
    command = [sys.executable, str(settings.project_root / SCRIPTS_DIR / script), *args]
    emit(f"$ python {SCRIPTS_DIR / script} {' '.join(args)}".rstrip())
    proc = subprocess.Popen(command, cwd=settings.project_root, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            text=True, bufsize=1)
    lines: list[str] = []
    assert proc.stdout is not None
    for line in proc.stdout:
        lines.append(line)
        emit(line.rstrip("\n"))
    code = proc.wait()
    if code != 0:
        tail = "".join(lines[-3:]).strip()
        raise StageFailed(f"{script} exited with status {code}: {tail}")
    return "".join(lines)


def inherited_parent(settings: Settings, run_id: str) -> str | None:
    """The run whose approved spec the drift stage inherited into this run's draft spec (None: not drift-planned)."""
    path = run_dir(settings, "spec", run_id) / DRAFT_SPEC
    if not path.is_file():
        return None
    try:
        parent = json.loads(path.read_text(encoding="utf-8")).get("parent")
    except (ValueError, AttributeError):
        return None
    return parent.get("run_id") if isinstance(parent, dict) else None


def run_stage_unless_approved(settings: Settings, script: str, run_id: str,
                              emit: Callable[[str], None] = print) -> str:
    """Run an LLM stage (profiler agent, planner) for ``run_id`` unless it is not needed: the run already has an approved
    spec, or the drift stage already planned its spec by inheritance. Then do nothing at all (no LLM call, no file
    touched), say so and pass the run id through."""
    if has_approved_spec(settings, run_id):
        emit(f"skipped: approved spec exists for {run_id}")
        return run_id
    parent = inherited_parent(settings, run_id)
    if parent:
        emit(f"skipped: spec of {run_id} was inherited from {parent} in drift mode")
        return run_id
    run_script(settings, script, run_id, emit=emit)
    return run_id


def run_drift_unless_approved(settings: Settings, run_id: str, emit: Callable[[str], None] = print) -> str:
    """The drift stage (deterministic, no LLM): skipped when the run already has an approved spec or an inherited draft
    (resume): running it again would reopen approval requests that were already decided."""
    if has_approved_spec(settings, run_id):
        emit(f"skipped: approved spec exists for {run_id}")
        return run_id
    parent = inherited_parent(settings, run_id)
    if parent:
        emit(f"skipped: spec of {run_id} was already planned in drift mode from {parent}")
        return run_id
    run_script(settings, "run_drift.py", run_id, emit=emit)
    return run_id


def parse_run_id(output: str) -> str:
    """The run id a landing script printed (``run_id: <id>``)."""
    found = RUN_ID_LINE.findall(output)
    if not found:
        raise StageFailed("landing printed no 'run_id: <id>' line")
    return found[-1]


def run_dir(settings: Settings, layer: str, run_id: str) -> Path:
    return settings.storage_root / layer / f"run_id={run_id}"


def is_landed(settings: Settings, run_id: str) -> bool:
    return run_dir(settings, "landing", run_id).is_dir()


def has_findings(settings: Settings, run_id: str) -> bool:
    return (run_dir(settings, "findings", run_id) / FINDINGS).is_file()


def has_draft_spec(settings: Settings, run_id: str) -> bool:
    return (run_dir(settings, "spec", run_id) / DRAFT_SPEC).is_file()


def has_approved_spec(settings: Settings, run_id: str) -> bool:
    return (run_dir(settings, "spec", run_id) / APPROVED_SPEC).is_file()


@dataclass(frozen=True)
class GateStatus:
    """State of the approval gate: open only with an approved spec file AND no pending approval request."""

    run_id: str
    approved_spec: bool
    pending: list[dict[str, Any]] = field(default_factory=list)

    @property
    def ready(self) -> bool:
        return self.approved_spec and not self.pending


def approval_gate_status(ops: Any, dsn: str, settings: Settings, run_id: str) -> GateStatus:
    pending = ops.list_approval_requests(dsn, run_id, "pending")
    return GateStatus(run_id, has_approved_spec(settings, run_id), list(pending))


def gate_instructions(status: GateStatus) -> str:
    """What the human has to do next (exact commands, real ids), or a note that the gate is open."""
    rid = status.run_id
    if status.ready:
        return f"approval gate open for {rid}: spec approved, no pending request"
    state = "spec approved" if status.approved_spec else "spec not finalized"
    lines = [f"approval gate CLOSED for {rid}: {state}, {len(status.pending)} pending request(s)",
             "Run in a terminal (after `source scripts/env.sh`):",
             f"  python scripts/pipeline/approvals.py list --run {rid} --status pending"]
    for r in status.pending:
        lines += [f"  # #{r['id']} {r['decision_id']}: {str(r['summary'])[:100]}",
                  f"  python scripts/pipeline/approvals.py show {r['id']}",
                  f"  python scripts/pipeline/approvals.py approve {r['id']}"]
    lines.append(f"  python scripts/pipeline/approvals.py finalize {rid}")
    return "\n".join(lines)
