"""Re-derive a saved spec's decision scoring and approvals from the stored decisions, with no LLM call.

Used after the approval policy or the rule pack changes: tiers, coverage and approval requirements are recomputed by
code; pending requests that no longer need a human are withdrawn, new required ones are opened, decided requests are
kept as history. The approved spec is rewritten when every required decision is approved.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from pipelineiq.agents.planner_agent import spec_path
from pipelineiq.agents.profiler_agent import load_profile
from pipelineiq.confidence import score_plan
from pipelineiq.profile_inventory import Inventory
from pipelineiq.rulepack import load_rule_pack
from pipelineiq.settings import Settings
from pipelineiq.spec import DecisionStatus, plan_from_document
from pipelineiq.spec_approval import SpecNotApprovable, finalize_spec


@dataclass
class RescoreReport:
    run_id: str
    required: list[dict[str, Any]] = field(default_factory=list)  # decisions needing approval, with request status
    now_auto: list[str] = field(default_factory=list)  # decisions that needed approval before and no longer do
    withdrawn: list[str] = field(default_factory=list)
    opened: list[str] = field(default_factory=list)
    pending: list[str] = field(default_factory=list)
    approved_spec: Path | None = None
    stale_approved_spec: bool = False


def rescore_spec(settings: Settings, run_id: str, ops: Any) -> RescoreReport:
    dsn = settings.ops_db_dsn
    draft_path = spec_path(settings, run_id)
    doc = json.loads(draft_path.read_text(encoding="utf-8"))
    profile = load_profile(settings, run_id)
    pack = load_rule_pack(settings.project_root / "rulepacks" / profile["rule_pack"])
    output = plan_from_document(doc)
    scored = {d.id: d for d in score_plan(output, pack, profile, Inventory(profile))}
    requests = {r["decision_id"]: r for r in ops.list_approval_requests(dsn, run_id=run_id)}
    report = RescoreReport(run_id)
    for d in doc["decisions"]:
        new = scored[d["id"]]
        was_required = d["approval_required"]
        d.update(tier=new.tier.value, coverage=new.coverage, approval_required=new.approval_required,
                 reasons=new.reasons,
                 status=(DecisionStatus.PENDING_APPROVAL if new.approval_required else DecisionStatus.AUTO_ACCEPTED).value)
        request = requests.get(d["id"])
        if new.approval_required:
            if request is None:
                ops.create_approval_request(dsn, run_id, d["id"], d["summary"], d["evidence_refs"] + new.reasons,
                                            {"chosen": d["chosen"], "tier": new.tier.value, "kind": d["kind"]},
                                            d["alternatives"])
                report.opened.append(d["id"])
            status = request["status"] if request else "pending"
            report.required.append({"id": d["id"], "kind": d["kind"], "tier": new.tier.value, "request": status,
                                    "summary": d["summary"]})
            if status not in ("approved", "changed"):
                report.pending.append(d["id"])
        else:
            if was_required:
                report.now_auto.append(d["id"])
            if request is not None and ops.withdraw_pending_approval(dsn, run_id, d["id"]):
                report.withdrawn.append(d["id"])
            ops.log_agent_action(dsn, run_id, "planner", "auto_accepted_decision",
                                 {"decision": d["id"], "reason": new.reasons[-1], "source": "rescore"}, "ok")
    draft_path.write_text(json.dumps(doc, indent=2, ensure_ascii=False), encoding="utf-8")
    ops.log_agent_action(dsn, run_id, "planner", "rescore_spec",
                         {"now_auto": report.now_auto, "withdrawn": report.withdrawn, "opened": report.opened,
                          "pending": report.pending}, "ok")
    if spec_path(settings, run_id, approved=True).is_file():
        try:
            report.approved_spec = finalize_spec(ops, dsn, settings, run_id)
        except SpecNotApprovable:
            report.stale_approved_spec = True
    return report
