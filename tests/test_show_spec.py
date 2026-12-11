import json
import sys
from pathlib import Path

from test_planner_agent import plan

from pipelineiq.agents.planner_agent import build_spec
from pipelineiq.profile_inventory import Inventory
from pipelineiq.rulepack import load_rule_pack
from pipelineiq.spec import PlannerOutput, resolve_spec

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts" / "pipeline"))
import show_spec  # noqa: E402


def test_show_spec_prints_names_per_source(make_telecom_profile, telecom_settings) -> None:
    profile = make_telecom_profile().profile
    pack = load_rule_pack(telecom_settings.project_root / "rulepacks" / "telecom_min")
    spec = build_spec(PlannerOutput.model_validate(plan()), "run_t", pack, profile)
    text = show_spec.render(json.loads(json.dumps(resolve_spec(spec, Inventory(profile)))))
    assert "T01 calls.csv/data -> call_record" in text
    assert "map  C003 call_start" in text and "-> call_record.call_start" in text
    assert "parse_datetime(call_start) %Y-%m-%d %H:%M:%S%.f [D01]" in text
    assert "subscriber_exists: call_record.subscriber_id <- calls.csv/data.subscriber_id" in text
    assert "D02 timestamp_semantics" in text and "APPROVAL" in text
