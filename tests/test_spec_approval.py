import json
import socket
import uuid

import pytest
from conftest import FakeOps
from test_planner_agent import PLAN, plan

from pipelineiq import ops_store
from pipelineiq.agents.planner_agent import build_spec
from pipelineiq.profile_inventory import Inventory
from pipelineiq.rulepack import load_rule_pack
from pipelineiq.settings import load_settings
from pipelineiq.spec import PlannerOutput, content_hash, resolve_spec
from pipelineiq.spec_approval import ApprovalError, SpecNotApprovable, decide, finalize_spec


@pytest.fixture
def drafted(make_telecom_profile, telecom_settings):
    profile = make_telecom_profile().profile
    pack = load_rule_pack(telecom_settings.project_root / "rulepacks" / "telecom_min")
    spec = build_spec(PlannerOutput.model_validate(plan()), "run_t", pack, profile)
    folder = telecom_settings.storage_root / "spec" / "run_id=run_t"
    folder.mkdir(parents=True)
    (folder / "pipeline_spec.json").write_text(json.dumps(resolve_spec(spec, Inventory(profile))))
    ops = FakeOps()
    for d in spec.pending_decisions():
        ops.create_approval_request("dsn", "run_t", d.id, d.summary, [], {}, d.alternatives)
    return ops, telecom_settings, folder


def test_finalize_blocks_while_pending(drafted) -> None:
    ops, settings, folder = drafted
    with pytest.raises(SpecNotApprovable, match=r"D02 \(pending\)"):
        finalize_spec(ops, "dsn", settings, "run_t")
    assert not (folder / "pipeline_spec.approved.json").exists()


def test_finalize_blocks_when_rejected_or_missing(drafted) -> None:
    ops, settings, _ = drafted
    decide(ops, "dsn", 1, "reject", "ann", "wrong basis")
    with pytest.raises(SpecNotApprovable, match=r"D02 \(rejected\)"):
        finalize_spec(ops, "dsn", settings, "run_t")
    with pytest.raises(SpecNotApprovable, match=r"D02 \(missing\)"):
        finalize_spec(FakeOps(), "dsn", settings, "run_t")


def test_finalize_succeeds_after_approval_with_hash_and_approvers(drafted) -> None:
    ops, settings, _ = drafted
    decide(ops, "dsn", 1, "approve", "ann", "confirmed with the vendor")
    path = finalize_spec(ops, "dsn", settings, "run_t")
    doc = json.loads(path.read_text())
    approval = doc.pop("approval")
    assert approval["content_hash"] == content_hash(doc)
    assert approval["approvers"][0]["decided_by"] == "ann" and approval["approvers"][0]["decision_id"] == "D02"
    assert {d["id"]: d["status"] for d in doc["decisions"]} == {
        "D01": "auto_accepted", "D02": "approved", "D03": "auto_accepted"}


def test_change_applies_the_chosen_alternative(drafted) -> None:
    ops, settings, _ = drafted
    decide(ops, "dsn", 1, "change", "ann", "it is the end", choice=1)
    doc = json.loads(finalize_spec(ops, "dsn", settings, "run_t").read_text())
    d02 = next(d for d in doc["decisions"] if d["id"] == "D02")
    assert d02["status"] == "changed" and d02["chosen"] == "call_start is the end" == d02["final_choice"]


def test_decide_validates_input_and_decides_once(drafted) -> None:
    ops, _, _ = drafted
    with pytest.raises(ApprovalError, match="reject needs a comment"):
        decide(ops, "dsn", 1, "reject", "ann")
    with pytest.raises(ApprovalError, match="between 1 and 1"):
        decide(ops, "dsn", 1, "change", "ann", "c", choice=2)
    with pytest.raises(ApprovalError, match="not found"):
        decide(ops, "dsn", 99, "approve", "ann")
    decide(ops, "dsn", 1, "approve", "ann")
    with pytest.raises(ValueError, match="already decided"):
        decide(ops, "dsn", 1, "approve", "bob")


def test_replanning_keeps_decided_requests() -> None:
    ops = FakeOps()
    ops.create_approval_request("dsn", "r", "D01", "s", [], {}, ["a"])
    decide(ops, "dsn", 1, "approve", "ann")
    assert ops.create_approval_request("dsn", "r", "D01", "new", [], {}, ["a"]) == 1
    assert ops.approvals[1]["status"] == "approved" and ops.approvals[1]["summary"] == "s"


def test_approval_lifecycle_in_postgres() -> None:
    settings = load_settings()
    try:
        socket.create_connection((settings.ops_db_host, settings.ops_db_port), timeout=1).close()
        ops_store.apply_schema(settings.ops_db_dsn)
    except Exception as exc:
        pytest.skip(f"ops database not available: {exc}")
    dsn, run_id = settings.ops_db_dsn, f"test_{uuid.uuid4().hex[:12]}"
    ops_store.create_run(dsn, run_id, "telecom_min", "planning")
    try:
        first = ops_store.create_approval_request(dsn, run_id, "D01", "unit", ["C001"], {"chosen": "x"}, ["y", "z"])
        assert ops_store.create_approval_request(dsn, run_id, "D01", "unit v2", ["C001"], {}, ["y"]) == first
        assert ops_store.get_approval_request(dsn, first)["summary"] == "unit v2"
        assert [r["id"] for r in ops_store.list_approval_requests(dsn, run_id, "pending")] == [first]
        done = decide(ops_store, dsn, first, "change", "ann", "use y", choice=1)
        assert done["status"] == "changed" and done["final_choice"] == "y" and done["decided_at"] is not None
        assert ops_store.create_approval_request(dsn, run_id, "D01", "unit v3", [], {}, []) == first
        assert ops_store.get_approval_request(dsn, first)["summary"] == "unit v2"
        with pytest.raises(ValueError, match="already decided"):
            ops_store.decide_approval(dsn, first, "approved", "bob", None)
    finally:
        with ops_store.connect(dsn) as conn, conn.cursor() as cur:
            for table in ("approval_request", "pipeline_run"):
                cur.execute(f"DELETE FROM {table} WHERE run_id=%s", (run_id,))
