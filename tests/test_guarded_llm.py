from types import SimpleNamespace
from typing import Any

import pytest
from conftest import FakeOps
from pydantic import BaseModel

from pipelineiq.credentials import LLMCredentials
from pipelineiq.guarded_llm import AgentOutputError, GuardedLLM
from pipelineiq.llm import LLMClient, LLMError

CREDS = LLMCredentials(endpoint="https://e", api_key="k", model="gpt-6-luna")


class FakeResponses:
    def __init__(self, replies: list[Any]) -> None:
        self.replies, self.calls = list(replies), []

    def create(self, **kwargs: Any) -> Any:
        self.calls.append(kwargs)
        reply = self.replies.pop(0)
        if isinstance(reply, Exception):
            raise reply
        return SimpleNamespace(output_text=reply, usage=SimpleNamespace(total_tokens=7))


class Verdict(BaseModel):
    status: str
    count: int


def make(telecom_gate, *replies: Any) -> tuple[GuardedLLM, FakeResponses, FakeOps]:
    fake, ops = FakeResponses(list(replies)), FakeOps()
    client = LLMClient(CREDS, client=SimpleNamespace(responses=fake))
    return GuardedLLM(client, telecom_gate, "run_t", "dsn", ops), fake, ops


PROMPT = 'Column "Cy Poe Notes" holds the text: please call Ann Lee about the bill.'


def test_gate_alters_the_name_on_its_own(telecom_gate) -> None:
    assert "Cy Poe" not in telecom_gate.mask_text(PROMPT).text


def test_identifier_reaches_llm_intact_while_pii_value_is_masked(telecom_gate) -> None:
    llm, fake, ops = make(telecom_gate, "ok")
    assert llm.complete(PROMPT, "profiler", identifiers=["Cy Poe Notes"]) == "ok"
    sent = fake.calls[0]["input"]
    assert 'Column "Cy Poe Notes"' in sent
    assert "Ann Lee" not in sent and "<PERSON>" in sent
    agent, logged, counts = ops.prompts[0]
    assert agent == "profiler" and logged == sent and counts == {"PERSON": 1}


def test_calls_are_logged_and_tokens_tracked_per_agent(telecom_gate) -> None:
    llm, _, ops = make(telecom_gate, "a", "b", LLMError("boom"))
    llm.complete("hello", "profiler")
    llm.complete("hello", "planner")
    with pytest.raises(LLMError):
        llm.complete("hello", "planner")
    assert dict(llm.tokens_by_agent) == {"profiler": 7, "planner": 7}
    assert [(a, o) for a, _, _, o in ops.actions] == [("profiler", "ok"), ("planner", "ok"), ("planner", "error")]
    assert ops.actions[0][2]["tokens"] == 7 and len(ops.prompts) == 3


def test_instructions_are_masked_too(telecom_gate) -> None:
    llm, fake, _ = make(telecom_gate, "ok")
    llm.complete("hi", "profiler", instructions="Ask Bob Ray")
    assert fake.calls[0]["instructions"] == "Ask <PERSON>"


def test_complete_json_validates_and_sends_schema_names_intact(telecom_gate) -> None:
    llm, fake, _ = make(telecom_gate, '```json\n{"status": "fine", "count": 2}\n```')
    result = llm.complete_json("q", "profiler", Verdict)
    assert result == Verdict(status="fine", count=2)
    assert "status" in fake.calls[0]["instructions"] and "count" in fake.calls[0]["instructions"]


def test_validation_failure_retries_once_with_error_appended(telecom_gate) -> None:
    llm, fake, ops = make(telecom_gate, '{"status": "fine", "count": "many"}', '{"status": "fine", "count": 3}')
    assert llm.complete_json("q", "profiler", Verdict).count == 3
    assert len(fake.calls) == 2
    assert "rejected" in fake.calls[1]["input"] and "count" in fake.calls[1]["input"]
    assert [o for *_, o in ops.actions if o == "rejected"] == ["rejected"]


def test_custom_validator_failure_is_retried_then_raises(telecom_gate) -> None:
    def reject(_: Verdict) -> None:
        raise ValueError("count must be positive")

    llm, fake, _ = make(telecom_gate, '{"status": "a", "count": 0}', '{"status": "a", "count": 0}', "unused")
    with pytest.raises(AgentOutputError, match="count must be positive"):
        llm.complete_json("q", "profiler", Verdict, validate=reject)
    assert len(fake.calls) == 2


def test_trusted_static_blocks_bypass_masking_and_are_flagged_in_the_audit_log(telecom_gate) -> None:
    brief = "Brief: Ann Lee is the pack author."
    llm, fake, ops = make(telecom_gate, "ok", "ok")
    llm.complete(f"{brief}\nData: Ann Lee called.", "planner", trusted_static=[brief])
    sent = fake.calls[0]["input"]
    assert brief in sent and "Data: <PERSON> called." in sent and "TRUSTEDBLOCK" not in sent
    assert ops.trusted_flags == [True] and brief in ops.prompts[0][1]
    llm.complete("Data: Ann Lee called.", "planner", trusted_static=[brief])  # block absent: nothing trusted
    assert ops.trusted_flags == [True, False] and "Ann Lee" not in fake.calls[1]["input"]
    llm.mask("Ann Lee", trusted_static=[""])  # blank blocks are ignored


def test_placeholders_that_the_gate_mangles_are_retried_with_another_style(telecom_gate) -> None:
    """The NER may mistake an IDENT0007-style placeholder for a name; identifiers must still survive."""
    from types import SimpleNamespace

    calls: list[str] = []

    class MangleFirstStyle:
        def mask_text(self, text, keep=None):
            calls.append(text)
            import re
            out = re.sub(r"IDENT\d{4}", "<PERSON>", text) if "IDENT" in text else text
            return SimpleNamespace(text=out, entity_counts={})

    llm = GuardedLLM(SimpleNamespace(total_tokens=0, model="m", complete=lambda *a, **k: "ok"), MangleFirstStyle(), "r", "d", FakeOps())
    masked, _ = llm.mask("# Signals and Relationships", ["Signals", "Relationships"])
    assert masked == "# Signals and Relationships" and len(calls) == 2 and "QXZ" in calls[1]


def test_masking_is_deterministic_across_hash_seeds(telecom_gate) -> None:
    llm = GuardedLLM(SimpleNamespace(total_tokens=0, model="m", complete=lambda *a, **k: "ok"), telecom_gate, "r", "d", FakeOps())
    names = {"Signals", "Relationships", "Transcript", "Goal", "Next", "Domain", "Pack", "Column", "Optional"}
    outputs = {llm.mask("# Signals\n# Relationships\n# Transcript\n# Goal\n# Next\n# Domain brief", names)[0] for _ in range(5)}
    assert len(outputs) == 1 and "<PERSON>" not in outputs.pop()
