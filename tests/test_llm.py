from types import SimpleNamespace
from typing import Any

import pytest

from pipelineiq.credentials import LLMCredentials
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
        return SimpleNamespace(output_text=reply, usage=SimpleNamespace(total_tokens=10))


def make_client(*replies: Any) -> tuple[LLMClient, FakeResponses]:
    fake = FakeResponses(list(replies))
    return LLMClient(CREDS, client=SimpleNamespace(responses=fake)), fake


def test_complete_passes_model_and_tracks_usage() -> None:
    client, fake = make_client("hello")
    assert client.complete("hi", instructions="be brief") == "hello"
    assert fake.calls[0] == {"model": "gpt-6-luna", "input": "hi", "instructions": "be brief"}
    assert (client.call_count, client.total_tokens) == (1, 10)


def test_complete_wraps_errors_and_empty_output() -> None:
    client, _ = make_client(RuntimeError("boom"), "  ")
    with pytest.raises(LLMError, match="boom"):
        client.complete("x")
    with pytest.raises(LLMError, match="empty"):
        client.complete("x")


def test_complete_json_strips_fences() -> None:
    client, _ = make_client('Here you go:\n```json\n{"a": 1, "b": {"c": 2}}\n```\nThanks')
    assert client.complete_json("q", required_keys=("a", "b")) == {"a": 1, "b": {"c": 2}}


def test_complete_json_retries_with_corrective_message() -> None:
    client, fake = make_client("not json at all", 'prefix {"status": "ok"} suffix')
    assert client.complete_json("q", required_keys=("status",)) == {"status": "ok"}
    assert len(fake.calls) == 2
    assert "invalid" in fake.calls[1]["input"] and fake.calls[1]["input"].startswith("q")
    assert client.call_count == 2 and client.total_tokens == 20


def test_complete_json_missing_keys_raises_after_attempts() -> None:
    client, fake = make_client('{"a": 1}', '{"a": 2}')
    with pytest.raises(LLMError, match="missing required keys"):
        client.complete_json("q", required_keys=("b",))
    assert "'b'" in fake.calls[1]["input"]
