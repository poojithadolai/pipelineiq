import json
from types import SimpleNamespace
from typing import Any

import pytest
from conftest import FakeOps
from test_agent_loop import ScriptedResponses

from pipelineiq.agents.profiler_agent import ProfileTools, ProfilerOutput, resolve_output, run_profiler_agent
from pipelineiq.profile_inventory import Inventory
from pipelineiq.profile_signals import detect_signals
from pipelineiq.credentials import LLMCredentials
from pipelineiq.guarded_llm import AgentOutputError, GuardedLLM
from pipelineiq.llm import LLMClient

CREDS = LLMCredentials(endpoint="https://e", api_key="k", model="gpt-6-luna")
CALLS = "calls.csv/data"


def tool(name: str, **args: Any) -> dict[str, Any]:
    return {"action": "tool", "tool": name, "args": args}


LONG_REASON = "expected by the domain brief and not an error"


def final(profile: dict[str, Any], drop: int = 0, ghost_column: bool = False,
          ghost_finding: bool = False, skip: int = 0, extra_ids: tuple[str, ...] = (),
          reason: str = LONG_REASON, role: str = "other", sensitive_on: str | None = None) -> dict[str, Any]:
    inv = Inventory(profile)
    calls = inv.table_id("calls.csv", "data")
    cid = lambda name: inv.column_id("calls.csv", "data", name)  # noqa: E731
    roles = [{"column_id": c.id, "inferred_role": role, "rationale": "test"} for c in inv.columns]
    if drop:
        roles = roles[:-drop]
    if ghost_column:
        roles.append({"column_id": "C999", "inferred_role": "other", "rationale": "invented"})
    findings = [
        {"column_id": cid("duration_sec"), "issue_type": "whitespace_padding",
         "evidence": "padded values", "proposed_treatment": "trim", "severity": "low"},
        {"table_id": calls, "issue_type": "duplicate_keys",
         "evidence": "2 groups", "proposed_treatment": "dedupe", "severity": "medium"},
    ]
    if ghost_finding:
        findings.append({**findings[0], "column_id": "C888"})
    if sensitive_on:
        findings.append({**findings[0], "issue_type": "sensitive_data", "column_id": cid(sensitive_on)})
    ids = [sig.id for sig in detect_signals(profile)]
    dismissed = [{"signal_id": i, "reason": reason} for i in ids[skip:]] + [
        {"signal_id": i, "reason": reason} for i in extra_ids
    ]
    return {"action": "final",
            "output": {"column_roles": roles, "findings": findings, "dismissed_signals": dismissed}}


@pytest.fixture
def setup(make_telecom_profile, telecom_settings, telecom_gate):
    profile = make_telecom_profile().profile

    def build(*replies: Any) -> tuple[GuardedLLM, ScriptedResponses, FakeOps]:
        fake, ops = ScriptedResponses(list(replies)), FakeOps()
        llm = GuardedLLM(LLMClient(CREDS, client=SimpleNamespace(responses=fake)), telecom_gate, "run_t", "dsn", ops)
        return llm, fake, ops

    return profile, build, telecom_settings


def test_profile_tools_expose_schema_statistics_and_masked_samples(setup) -> None:
    profile, _, _ = setup
    tools = ProfileTools(profile)
    refs = {t["table"] for t in tools.list_tables()}
    assert refs == {"calls.csv/data", "subscribers.csv/data"}
    table = tools.get_table_profile(CALLS)
    assert set(table["columns"]) == {"call_id", "subscriber_id", "call_start", "duration_sec", "exported_at"}
    assert set(table["columns"]["duration_sec"]) <= {"numeric_share", "datetime_share", "distinct_count", "sensitive"}
    assert "duplicate_checks" not in table["observations"]  # already in the signals
    assert tools.get_table_profile("T01")["table"] == tools.get_table_profile(CALLS)["table"]
    assert tools.get_column_profile("T01", "C003")["column"] == "call_start"
    assert tools.get_column_profile(CALLS, "call_start")["datetime_unparseable_examples"] == ["2024-02-30 09:10:00"]
    sample = tools.get_masked_sample("subscribers.csv/data", n=2)
    assert len(sample) == 2 and all(row["subscriber_name"] == "<PERSON>" for row in sample)
    rel = tools.get_relationships()[0]
    assert rel["to"]["table_ref"] == "subscribers.csv/data"
    with pytest.raises(ValueError, match="unknown column"):
        tools.get_column_profile(CALLS, "ghost")


def test_tool_run_is_accepted_and_saved(setup) -> None:
    profile, build, settings = setup
    llm, fake, ops = build(
        tool("get_table_profile", table=CALLS),
        tool("get_column_profile", table=CALLS, column="ghost"),
        tool("get_relationships"),
        final(profile),
    )
    result = run_profiler_agent(llm, settings, "run_t")
    assert result.steps == 4 and result.tokens == 40
    first = fake.calls[0]["input"]
    assert "calls.csv/data" in first and "Telecom proof pack" in first
    assert "C004 duration_sec number" in first and "T01 calls.csv/data" in first
    assert "S001 " in first and "numeric_share" not in first  # statistics come only from tools
    assert "duration_sec" in fake.calls[1]["input"]
    assert "unknown column 'ghost'" in fake.calls[2]["input"]
    assert "Ann Lee" not in "".join(c["input"] for c in fake.calls)
    saved = json.loads(result.findings_path.read_text())
    assert saved["steps"] == 4 and saved["findings"][1]["column"] is None
    assert saved["findings"][0]["source_file"] == "calls.csv" and saved["findings"][0]["column"] == "duration_sec"
    assert {"source_file": "subscribers.csv", "table": "data", "column": "plan"}.items() <= next(
        r for r in saved["column_roles"] if r["column"] == "plan").items()
    assert all("column_id" not in r for r in saved["column_roles"])
    assert ops.actions[-1][1] == "save_findings" and ops.actions[-1][2]["steps"] == 4


def test_hallucinated_column_is_rejected_then_recovers(setup) -> None:
    profile, build, settings = setup
    llm, fake, _ = build(final(profile, ghost_column=True), final(profile))
    assert run_profiler_agent(llm, settings, "run_t").steps == 2
    retry = fake.calls[1]["input"]
    assert "unknown column_id 'C999'" in retry and "valid column ids are C001..C008" in retry


def test_missing_role_and_unknown_finding_target_are_rejected_then_recover(setup) -> None:
    profile, build, settings = setup
    llm, fake, _ = build(final(profile, drop=1, ghost_finding=True), final(profile))
    run_profiler_agent(llm, settings, "run_t")
    retry = fake.calls[1]["input"]
    assert "missing 1 column ids" in retry and "first missing: C008 (subscribers.csv/data.plan)" in retry
    assert "unknown column_id 'C888'" in retry


def test_persistent_bad_output_raises_and_saves_nothing(setup) -> None:
    profile, build, settings = setup
    llm, _, _ = build(final(profile, drop=2), final(profile, drop=2))
    with pytest.raises(AgentOutputError):
        run_profiler_agent(llm, settings, "run_t")
    assert not (settings.storage_root / "findings").exists()


def test_failure_writes_masked_debug_transcript(setup) -> None:
    profile, build, settings = setup
    llm, _, _ = build(tool("get_masked_sample", table="T02"), final(profile, drop=2), final(profile, drop=2))
    with pytest.raises(AgentOutputError) as info:
        run_profiler_agent(llm, settings, "run_t")
    path = info.value.debug_path
    assert path == settings.storage_root / "debug" / "run_id=run_t" / "profiler_transcript.txt"
    text = path.read_text()
    assert "FAILURE" in text and "Observation (get_masked_sample)" in text and "<PERSON>" in text
    assert "Ann Lee" not in text and text.count("--- rejected answer") == 2 and "C007" in text


def test_step_limit_also_writes_debug_transcript(setup) -> None:
    _, build, settings = setup
    llm, _, _ = build(*[tool("get_relationships")] * 12)
    with pytest.raises(AgentOutputError, match="12 steps") as info:
        run_profiler_agent(llm, settings, "run_t")
    assert info.value.debug_path.is_file()


def test_tool_results_are_size_capped(setup) -> None:
    profile, _, _ = setup
    result = ProfileTools(profile, max_chars=200).get_table_profile("T01")
    assert result["truncated"] is True and len(result["partial_json"]) == 200 and result["total_chars"] > 200


def test_id_mapping_round_trip(setup) -> None:
    profile, _, _ = setup
    inv = Inventory(profile)
    assert [c.id for c in inv.columns] == [f"C{n:03d}" for n in range(1, 9)]
    assert all(inv.column_by_id[inv.column_id(c.source_file, c.table, c.column)] == c for c in inv.columns)
    assert inv.table_by_id[inv.table_id("subscribers.csv", "data")].ref == "subscribers.csv/data"
    out = ProfilerOutput.model_validate(final(profile)["output"])
    resolved = resolve_output(out, profile)
    assert len(resolved["column_roles"]) == 8
    assert {(r["source_file"], r["table"], r["column"]) for r in resolved["column_roles"]} == {
        (c.source_file, c.table, c.column) for c in inv.columns}
    assert resolved["findings"][1] == {**resolved["findings"][1], "column": None, "table": "data"}


def test_unaccounted_signal_is_rejected_then_accepted(setup) -> None:
    profile, build, settings = setup
    llm, fake, _ = build(final(profile, skip=1), final(profile))
    run_profiler_agent(llm, settings, "run_t")
    assert "signals not accounted for" in fake.calls[1]["input"] and "S001" in fake.calls[1]["input"]
    assert "S001" in fake.calls[0]["input"] and "missing_values" in fake.calls[0]["input"]


def test_signal_ids_on_findings_count_as_accounted(setup) -> None:
    profile, build, settings = setup
    out = final(profile, skip=100)
    out["output"]["findings"][0]["signal_ids"] = [s.id for s in detect_signals(profile)]
    llm, fake, _ = build(out)
    assert run_profiler_agent(llm, settings, "run_t").steps == 1


def test_unknown_signal_id_is_rejected(setup) -> None:
    profile, build, settings = setup
    llm, fake, _ = build(final(profile, extra_ids=("S999",)), final(profile))
    run_profiler_agent(llm, settings, "run_t")
    assert "unknown signal ids ['S999']" in fake.calls[1]["input"]


def test_short_dismissal_reason_is_rejected(setup) -> None:
    profile, build, settings = setup
    llm, fake, _ = build(final(profile, reason="not an issue"), final(profile))
    run_profiler_agent(llm, settings, "run_t")
    assert "at least 20 characters" in fake.calls[1]["input"]


def test_sensitive_data_on_identifier_column_is_rejected(setup) -> None:
    profile, build, settings = setup
    llm, fake, _ = build(final(profile, sensitive_on="call_id"), final(profile))
    run_profiler_agent(llm, settings, "run_t")
    assert "sensitive_data on" in fake.calls[1]["input"] and "personal_data or free_text" in fake.calls[1]["input"]
    ok = final(profile, sensitive_on="call_id", role="personal_data")
    llm, fake, _ = build(ok)
    assert run_profiler_agent(llm, settings, "run_t").steps == 1


BRIEF = "Calls are billed per second.\nA blank duration_sec means the call was\nnot answered, not missing data."


def _run_with_brief(build, profile, reason: str):
    from pipelineiq.agents.profiler_agent import ProfilerAgent

    missing = next(s.id for s in detect_signals(profile) if s.issue_type == "missing_values")
    out = final(profile)
    for d in out["output"]["dismissed_signals"]:
        if d["signal_id"] == missing:
            d["reason"] = reason
    llm, fake, _ = build(out, final(profile))
    ProfilerAgent(llm).run({"profile": profile, "domain_brief": BRIEF})
    return fake


def test_missing_values_dismissed_with_verbatim_brief_quote_is_accepted(setup) -> None:
    profile, build, _ = setup
    fake = _run_with_brief(build, profile, 'Valid by design: "A blank duration_sec means the call was not answered".')
    assert len(fake.calls) == 1


def test_paraphrased_brief_quote_is_rejected(setup) -> None:
    profile, build, _ = setup
    fake = _run_with_brief(build, profile, 'Valid by design: "blank durations are unanswered calls".')
    assert len(fake.calls) == 2 and "not verbatim in the domain brief" in fake.calls[1]["input"]
