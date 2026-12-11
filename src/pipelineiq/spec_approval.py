"""Human approval gate for the pipeline spec: apply decisions and finalize the spec.

``ops`` is the ops-store module (or a test double with the same functions).
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from pipelineiq.settings import Settings
from pipelineiq.spec import DecisionStatus, content_hash

ACCEPTED = ("approved", "changed")


class ApprovalError(ValueError):
    """An approval action is invalid."""


class SpecNotApprovable(RuntimeError):
    """Required decisions are still pending or rejected."""

    def __init__(self, open_decisions: list[tuple[str, str]]) -> None:
        self.open_decisions = open_decisions
        super().__init__("open decisions: " + ", ".join(f"{d} ({s})" for d, s in open_decisions))


def decide(
    ops: Any, dsn: str, approval_id: int, action: str, by: str, comment: str | None = None, choice: int | None = None
) -> dict[str, Any]:
    """Apply ``approve``, ``reject`` or ``change`` (choice = 1-based alternative) to a pending request."""
    request = ops.get_approval_request(dsn, approval_id)
    if request is None:
        raise ApprovalError(f"approval request {approval_id} not found")
    if action == "approve":
        return ops.decide_approval(dsn, approval_id, "approved", by, comment)
    if action == "reject":
        if not comment:
            raise ApprovalError("reject needs a comment")
        return ops.decide_approval(dsn, approval_id, "rejected", by, comment)
    if action == "change":
        alternatives = request["alternatives"]
        if choice is None or not 1 <= choice <= len(alternatives):
            raise ApprovalError(f"change needs --choice between 1 and {len(alternatives)}")
        if not comment:
            raise ApprovalError("change needs a comment")
        return ops.decide_approval(dsn, approval_id, "changed", by, comment, str(alternatives[choice - 1]))
    raise ApprovalError(f"unknown action {action!r}")


def finalize_spec(ops: Any, dsn: str, settings: Settings, run_id: str) -> Path:
    """Write ``pipeline_spec.approved.json`` once every required decision is approved or changed."""
    folder = settings.storage_root / "spec" / f"run_id={run_id}"
    draft = json.loads((folder / "pipeline_spec.json").read_text(encoding="utf-8"))
    requests: Mapping[str, dict[str, Any]] = {
        r["decision_id"]: r for r in ops.list_approval_requests(dsn, run_id=run_id)
    }
    open_decisions: list[tuple[str, str]] = []
    approvers: list[dict[str, Any]] = []
    for decision in draft["decisions"]:
        if not decision["approval_required"]:
            continue
        request = requests.get(decision["id"])
        status = request["status"] if request else "missing"
        if status not in ACCEPTED:
            open_decisions.append((decision["id"], status))
            continue
        decision["status"] = DecisionStatus.APPROVED.value if status == "approved" else DecisionStatus.CHANGED.value
        if status == "changed":
            decision["final_choice"] = request["final_choice"]
            decision["chosen"] = request["final_choice"]
        approvers.append({"decision_id": decision["id"], "status": status, "decided_by": request["decided_by"],
                          "decided_at": str(request["decided_at"]), "comment": request["comment"]})
    if open_decisions:
        raise SpecNotApprovable(open_decisions)
    draft.pop("generated_at", None)
    approved = {**draft, "approval": {"content_hash": content_hash(draft), "approvers": approvers,
                                      "finalized_at": datetime.now(UTC).isoformat(timespec="seconds")}}
    path = folder / "pipeline_spec.approved.json"
    path.write_text(json.dumps(approved, indent=2, ensure_ascii=False), encoding="utf-8")
    return path
