import json
from types import SimpleNamespace
from typing import Any

import pytest
from conftest import FakeOps

from pipelineiq.agents.profiler_agent import profile_columns, run_profiler_agent
from pipelineiq.credentials import LLMCredentials
from pipelineiq.guarded_llm import AgentOutputError, GuardedLLM
from pipelineiq.llm import LLMClient

CREDS = LLMCredentials(endpoint="https://e", api_key="k", model="gpt-6-luna")


class FakeResponses:
    def __init__(self, replies: list[str]) -> None:
        self.replies, self.calls = list(replies), []

    def create(self, **kwargs: Any) -> Any:
        self.calls.append(kwargs)
        return SimpleNamespace(output_text=self.replies.pop(0), usage=SimpleNamespace(total_tokens=100))


def reply(profile: dict[str, Any], drop: int = 0, ghost_column: bool = False, ghost_finding: bool = False) -> str:
    roles = [
        {"source_file": f, "table": t, "column": c, "inferred_role": "other", "rationale": "test"}
        for f, t, c in sorted(profile_columns(profile))
    ]
    if drop:
        roles = roles[:-drop]
    if ghost_column:
        roles.append({"source_file": "calls.csv", "table": "data", "column": "ghost", "inferred_role": "other",
                      "rationale": "invented"})
    findings = [
        {"source_file": "calls.csv", "table": "data", "column": "duration_sec", "issue_type": "whitespace_padding",
         "evidence": "padded values", "proposed_treatment": "trim", "severity": "low"},
        {"source_file": "calls.csv", "table": "data", "column": None, "issue_type": "duplicate_keys",
         "evidence": "2 groups", "proposed_treatment": "dedupe", "severity": "medium"},
    ]
    if ghost_finding:
        findings.append({**findings[0], "source_file": "nowhere.csv"})
    return json.dumps({"column_roles": roles, "findings": findings})


@pytest.fixture
def setup(make_telecom_profile, telecom_settings, telecom_gate):
    profile = make_telecom_profile().profile

    def build(*replies: str) -> tuple[GuardedLLM, FakeResponses, FakeOps]:
        fake, ops = FakeResponses(list(replies)), FakeOps()
        llm = GuardedLLM(LLMClient(CREDS, client=SimpleNamespace(responses=fake)), telecom_gate, "run_t", "dsn", ops)
        return llm, fake, ops

    return profile, build, telecom_settings


def test_valid_output_is_accepted_and_saved(setup) -> None:
    profile, build, settings = setup
    llm, fake, ops = build(reply(profile))
    result = run_profiler_agent(llm, settings, "run_t")
    assert len(fake.calls) == 1 and result.tokens == 100
    assert len(result.output.column_roles) == len(profile_columns(profile))
    saved = json.loads(result.findings_path.read_text())
    assert result.findings_path == settings.storage_root / "findings" / "run_id=run_t" / "findings.json"
    assert saved["findings"][1]["column"] is None and saved["rule_pack"] == "telecom_min"
    assert ops.actions[-1][1] == "save_findings"


def test_prompt_comes_from_the_profile_and_brief_with_names_intact_and_pii_masked(setup) -> None:
    profile, build, settings = setup
    llm, fake, _ = build(reply(profile))
    run_profiler_agent(llm, settings, "run_t")
    sent = fake.calls[0]["input"]
    for name in ("calls.csv", "subscribers.csv", "duration_sec", "subscriber_name", "call_start"):
        assert name in sent
    assert "Telecom proof pack" in sent
    assert "Ann Lee" not in sent and "Flo Day" not in sent


def test_hallucinated_column_is_rejected_then_recovers(setup) -> None:
    profile, build, settings = setup
    llm, fake, ops = build(reply(profile, ghost_column=True), reply(profile))
    result = run_profiler_agent(llm, settings, "run_t")
    assert len(fake.calls) == 2 and result.tokens == 200
    assert "ghost" in fake.calls[1]["input"] and "not in the profile" in fake.calls[1]["input"]
    assert any(outcome == "rejected" for *_, outcome in ops.actions)


def test_missing_role_is_rejected_then_recovers(setup) -> None:
    profile, build, settings = setup
    llm, fake, _ = build(reply(profile, drop=1), reply(profile))
    run_profiler_agent(llm, settings, "run_t")
    assert len(fake.calls) == 2 and "missing roles" in fake.calls[1]["input"]


def test_hallucinated_finding_target_is_rejected(setup) -> None:
    profile, build, settings = setup
    llm, fake, _ = build(reply(profile, ghost_finding=True), reply(profile))
    run_profiler_agent(llm, settings, "run_t")
    assert "unknown source_file/table" in fake.calls[1]["input"]


def test_persistent_bad_output_raises_and_saves_nothing(setup) -> None:
    profile, build, settings = setup
    llm, _, _ = build(reply(profile, drop=2), reply(profile, drop=2))
    with pytest.raises(AgentOutputError):
        run_profiler_agent(llm, settings, "run_t")
    assert not (settings.storage_root / "findings").exists()
