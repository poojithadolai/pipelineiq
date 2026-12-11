import json
from collections.abc import Mapping
from types import SimpleNamespace
from typing import Any

import pytest
from conftest import FakeOps
from pydantic import BaseModel

from pipelineiq.agents.agent_spec import AgentSpecError, load_agent_spec, parse_agent_spec
from pipelineiq.agents.base import Agent, AgentStepLimitError, Tool, ToolRegistry, _Entry, check_args, render_transcript
from pipelineiq.credentials import LLMCredentials
from pipelineiq.guarded_llm import AgentOutputError, GuardedLLM
from pipelineiq.llm import LLMClient

CREDS = LLMCredentials(endpoint="https://e", api_key="k", model="gpt-6-luna")

DEFINITION = """---
name: calculator
purpose: Add numbers with tools.
allowed_tools: [add, echo, explode]
output_model: Answer
max_steps: {max_steps}
---
You add numbers using the add tool and report the result.
"""


class ScriptedResponses:
    """Fake Responses API: returns scripted replies in order and records every request."""

    def __init__(self, replies: list[Any]) -> None:
        self.replies, self.calls = [r if isinstance(r, str) else json.dumps(r) for r in replies], []

    def create(self, **kwargs: Any) -> Any:
        self.calls.append(kwargs)
        return SimpleNamespace(output_text=self.replies.pop(0), usage=SimpleNamespace(total_tokens=10))


class Answer(BaseModel):
    answer: int


class CalculatorAgent(Agent[Answer]):
    definition = "calculator"
    output_model = Answer

    def __init__(self, llm: GuardedLLM, max_steps: int = 5) -> None:
        self.calls: list[str] = []
        super().__init__(llm, parse_agent_spec(DEFINITION.format(max_steps=max_steps)))

    def build_goal(self, context: Mapping[str, Any]) -> str:
        return "Compute 2 + 3."

    def _record(self, name: str, value: Any) -> Any:
        self.calls.append(name)
        return value

    def tools(self, context: Mapping[str, Any]) -> ToolRegistry:
        ints = {"type": "object", "properties": {"a": {"type": "integer"}, "b": {"type": "integer"}},
                "required": ["a", "b"]}
        return ToolRegistry([
            Tool("add", "Add two integers.", ints, lambda a, b: self._record("add", {"sum": a + b})),
            Tool("echo", "Echo text.", {"type": "object", "properties": {"text": {"type": "string"}},
                                        "required": ["text"]}, lambda text: self._record("echo", text)),
            Tool("explode", "Always fails.", {"type": "object", "properties": {}},
                 lambda: (_ for _ in ()).throw(RuntimeError("kaboom"))),
            Tool("secret", "Offered by code but not allowlisted.", {"type": "object", "properties": {}},
                 lambda: self._record("secret", "leaked")),
        ])

    def validate(self, output: Answer, context: Mapping[str, Any]) -> None:
        if output.answer < 0:
            raise ValueError("answer must not be negative")


def tool(name: str, **args: Any) -> dict[str, Any]:
    return {"action": "tool", "tool": name, "args": args}


def final(answer: Any) -> dict[str, Any]:
    return {"action": "final", "output": {"answer": answer}}


@pytest.fixture
def make_agent(telecom_gate):
    def build(*replies: Any, max_steps: int = 5) -> tuple[CalculatorAgent, ScriptedResponses, FakeOps]:
        fake, ops = ScriptedResponses(list(replies)), FakeOps()
        llm = GuardedLLM(LLMClient(CREDS, client=SimpleNamespace(responses=fake)), telecom_gate, "run_t", "dsn", ops)
        return CalculatorAgent(llm, max_steps), fake, ops

    return build


def steps(ops: FakeOps) -> list[dict[str, Any]]:
    return [{**detail, "outcome": outcome} for _, action, detail, outcome in ops.actions if action == "agent_step"]


def test_tool_then_final(make_agent) -> None:
    agent, fake, ops = make_agent(tool("add", a=2, b=3), final(5))
    result = agent.run({})
    assert result.output == Answer(answer=5) and result.steps == 2 and result.tokens == 20
    assert agent.calls == ["add"]
    second = fake.calls[1]["input"]
    assert "Observation (add)" in second and '{"sum": 5}' in second
    assert "add" in fake.calls[0]["instructions"] and "You add numbers" in fake.calls[0]["instructions"]
    logged = steps(ops)
    assert logged[0]["tool"] == "add" and logged[0]["tokens"] == 10 and logged[0]["outcome"] == "ok"
    assert '"a": 2' in logged[0]["args"]
    assert logged[1]["kind"] == "final" and logged[1]["outcome"] == "ok"
    assert not [a for _, a, _, _ in ops.actions if a == "llm_call"]


def test_unknown_and_non_allowlisted_tools_become_observations(make_agent) -> None:
    agent, fake, ops = make_agent(tool("delete_everything"), tool("secret"), final(5))
    assert agent.run({}).steps == 3
    assert "unknown tool 'delete_everything'" in fake.calls[1]["input"]
    assert "unknown tool 'secret'" in fake.calls[2]["input"]
    assert "secret" not in agent.calls
    assert [s["outcome"] for s in steps(ops)] == ["error", "error", "ok"]


def test_bad_args_and_tool_exceptions_become_observations(make_agent) -> None:
    agent, fake, _ = make_agent(tool("add", a="two"), tool("add", a=1, b=2, c=3), tool("explode"), "not json", final(5))
    assert agent.run({}).output.answer == 5
    assert agent.calls == []
    assert "bad arguments for add" in fake.calls[1]["input"] and "missing required argument 'b'" in fake.calls[1]["input"]
    assert "unknown argument 'c'" in fake.calls[2]["input"]
    assert "RuntimeError: kaboom" in fake.calls[3]["input"]
    assert "protocol error" in fake.calls[4]["input"]


def test_max_steps_exceeded(make_agent) -> None:
    agent, fake, ops = make_agent(tool("add", a=1, b=1), tool("add", a=1, b=1), final(5), max_steps=2)
    with pytest.raises(AgentStepLimitError, match="2 steps"):
        agent.run({})
    assert len(fake.calls) == 2
    assert "last step" in fake.calls[1]["input"]
    assert steps(ops)[-1]["kind"] == "step_limit"


def test_tool_result_is_masked_before_it_reaches_the_model(make_agent) -> None:
    agent, fake, _ = make_agent(tool("echo", text="hello"), final(5))
    agent.tools = lambda context: ToolRegistry([  # type: ignore[method-assign]
        Tool("add", "", {"type": "object", "properties": {}}, lambda: 0),
        Tool("echo", "", {"type": "object", "properties": {"text": {"type": "string"}}},
             lambda text: "Please call Ann Lee about the bill"),
        Tool("explode", "", {"type": "object", "properties": {}}, lambda: 0),
    ])
    result = agent.run({})
    assert "Ann Lee" not in fake.calls[1]["input"] and "<PERSON>" in fake.calls[1]["input"]
    assert "Ann Lee" not in "".join(result.transcript)


def test_invalid_final_gets_one_corrective_retry(make_agent) -> None:
    agent, fake, ops = make_agent(final("five"), final(5))
    result = agent.run({})
    assert result.output.answer == 5 and result.steps == 2
    assert "final answer rejected" in fake.calls[1]["input"] and "answer" in fake.calls[1]["input"]
    assert [s["outcome"] for s in steps(ops)] == ["rejected", "ok"]


def test_retry_is_granted_even_on_the_last_step(make_agent) -> None:
    agent, fake, _ = make_agent(final(-1), final(5), max_steps=1)
    assert agent.run({}).output.answer == 5 and len(fake.calls) == 2


def test_second_invalid_final_raises(make_agent) -> None:
    agent, _, _ = make_agent(final(-1), final(-2), final(5))
    with pytest.raises(AgentOutputError, match="must not be negative"):
        agent.run({})


def test_check_args_subset() -> None:
    schema = {"type": "object", "properties": {"n": {"type": "integer", "minimum": 1, "maximum": 5},
                                               "mode": {"type": "string", "enum": ["a", "b"]}},
              "required": ["n"]}
    assert check_args(schema, {"n": 3, "mode": "a"}) == []
    assert check_args(schema, {"n": True}) == ["argument 'n' must be of type integer"]
    assert check_args(schema, {"n": 9, "mode": "z"}) == ["argument 'n' must be <= 5", "argument 'mode' must be one of ['a', 'b']"]
    assert check_args(schema, []) == ["args must be a JSON object"]


# --- definition files -------------------------------------------------------------------------


def test_profiler_definition_file_loads() -> None:
    spec = load_agent_spec("profiler")
    assert spec.output_model == "ProfilerOutput" and spec.max_steps >= 10
    assert "get_relationships" in spec.allowed_tools and "inferred_role" in spec.instructions


@pytest.mark.parametrize(
    ("text", "message"),
    [
        ("no front matter here", "front matter"),
        (DEFINITION.format(max_steps=0), "max_steps"),
        (DEFINITION.format(max_steps=3).replace("purpose:", "colour: red\npurpose:"), "colour"),
        (DEFINITION.format(max_steps=3).replace("[add, echo, explode]", "[add, add]"), "duplicates"),
        (DEFINITION.format(max_steps=3).replace("You add numbers using the add tool and report the result.", "  "),
         "empty"),
        (DEFINITION.format(max_steps=3).replace("output_model: Answer\n", ""), "output_model"),
        (DEFINITION.format(max_steps=3).replace("max_steps", "instructions: x\nmax_steps"), "markdown body"),
    ],
)
def test_bad_definitions_are_rejected(text: str, message: str) -> None:
    with pytest.raises(AgentSpecError, match=message):
        parse_agent_spec(text)


def test_definition_name_must_match_file(tmp_path) -> None:
    (tmp_path / "other.md").write_text(DEFINITION.format(max_steps=3), encoding="utf-8")
    with pytest.raises(AgentSpecError, match="does not match"):
        load_agent_spec("other", tmp_path)


def test_agent_rejects_mismatched_output_model_and_missing_tools(make_agent) -> None:
    agent, _, _ = make_agent()
    with pytest.raises(AgentSpecError, match="expects Answer"):
        CalculatorAgent.output_model = BaseModel  # type: ignore[misc]
        try:
            CalculatorAgent(agent.llm)
        finally:
            CalculatorAgent.output_model = Answer
    with pytest.raises(AgentSpecError, match="not provided"):
        agent.tools = lambda context: ToolRegistry()  # type: ignore[method-assign]
        agent.run({})


def test_old_observations_are_shortened_and_recent_ones_kept() -> None:
    entries = [_Entry(f"## Step {i}\n", "x" * 1000, compactable=True) for i in range(1, 8)]
    entries.insert(2, _Entry("## err\n", "e" * 1000, compactable=False))
    out = render_transcript(entries, keep=4)
    assert [len(t) > 900 for t in out].count(True) == 5  # 4 recent observations + the error entry
    assert "shortened" in out[0] and len(out[0]) < 500
    assert out[2] == "## err\n" + "e" * 1000
    assert all("shortened" not in t for t in out[-4:])


def test_loop_sends_compacted_history_and_reports_progress(make_agent) -> None:
    filler = ("reading 42 kWh ok; " * 120)[:2000]  # realistic text: a run of one letter is mistaken for a name by the NER
    replies = [tool("echo", text=filler) for _ in range(6)] + [final(5)]
    agent, fake, _ = make_agent(*replies, max_steps=10)
    events: list[dict[str, Any]] = []
    agent.on_step = events.append
    agent.run({})
    last = fake.calls[-1]["input"]
    assert last.count("older observation shortened") == 2 and last.count("Observation (echo): " + filler) == 4
    assert [e["step"] for e in events] == list(range(1, 8)) and events[0]["tool"] == "echo"
    assert events[-1]["total_tokens"] == 70
