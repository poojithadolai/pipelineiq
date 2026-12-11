"""Agent base: a definition file + allowlisted tools + a plain-JSON tool loop over GuardedLLM.

Each turn the model replies with ONE JSON object, either
``{"action": "tool", "tool": <name>, "args": {...}}`` or ``{"action": "final", "output": {...}}``.
Only allowlisted tools run. Unknown tools, bad arguments and tool exceptions come back to the model
as observations. Every observation is masked before it joins the transcript, and every prompt is
masked again by GuardedLLM. The final output must pass the output model and the agent's deterministic
checks, with one corrective retry. Each step is logged to agent_action_log.
"""

from __future__ import annotations

import json
from abc import ABC, abstractmethod
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Annotated, Any, ClassVar, Generic, Literal

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, ValidationError

from pipelineiq.agents.agent_spec import AgentSpec, AgentSpecError, load_agent_spec, load_protocol
from pipelineiq.guarded_llm import AgentOutputError, GuardedLLM, OutputT, schema_identifiers
from pipelineiq.llm import extract_json_object

MAX_OBSERVATION_CHARS = 12_000
MAX_LOGGED_ARGS_CHARS = 1_000
KEEP_RECENT_OBSERVATIONS = 4
OLD_OBSERVATION_CHARS = 300
_JSON_TYPES: dict[str, tuple[type, ...]] = {
    "string": (str,),
    "integer": (int,),
    "number": (int, float),
    "boolean": (bool,),
    "object": (dict,),
    "array": (list,),
}


class AgentStepLimitError(AgentOutputError):
    """Raised when the agent does not produce an accepted final answer within its step budget."""


def attach_debug(exc: AgentOutputError, transcript: list[str], rejected: list[str]) -> AgentOutputError:
    """Attach the masked transcript and rejected answers to a failure for later debugging."""
    exc.transcript = transcript  # type: ignore[attr-defined]
    exc.rejected_answers = rejected  # type: ignore[attr-defined]
    return exc


def write_debug_transcript(storage_root: Path, run_id: str, agent: str, exc: BaseException) -> Path | None:
    """Write ``debug/run_id=<id>/<agent>_transcript.txt`` for a failed run; None if nothing was captured."""
    transcript = getattr(exc, "transcript", None)
    if transcript is None:
        return None
    path = storage_root / "debug" / f"run_id={run_id}" / f"{agent}_transcript.txt"
    path.parent.mkdir(parents=True, exist_ok=True)
    rejected = getattr(exc, "rejected_answers", [])
    parts = [f"FAILURE: {exc}", "", "=== TRANSCRIPT (masked) ===", *transcript, "",
             f"=== REJECTED FINAL ANSWERS ({len(rejected)}) ==="]
    parts += [f"--- rejected answer {i} ---\n{text}" for i, text in enumerate(rejected, start=1)]
    path.write_text("\n".join(parts), encoding="utf-8")
    return path


@dataclass(frozen=True)
class Tool:
    """A callable the model may request; ``parameters`` is a JSON schema of type object."""

    name: str
    description: str
    parameters: dict[str, Any]
    function: Callable[..., Any]

    def catalog_entry(self) -> dict[str, Any]:
        return {"name": self.name, "description": self.description, "parameters": self.parameters}


def check_args(schema: Mapping[str, Any], args: Any) -> list[str]:
    """Small JSON-schema subset check: required, unknown keys, primitive types, enum, min/max."""
    if not isinstance(args, dict):
        return ["args must be a JSON object"]
    props: Mapping[str, Any] = schema.get("properties", {})
    errors = [f"missing required argument {name!r}" for name in schema.get("required", []) if name not in args]
    if not schema.get("additionalProperties", False):
        errors += [f"unknown argument {name!r}" for name in args if name not in props]
    for name, value in args.items():
        spec = props.get(name)
        if spec is None:
            continue
        expected = spec.get("type")
        allowed = _JSON_TYPES.get(expected, (object,))
        if isinstance(value, bool) and expected in ("integer", "number") or not isinstance(value, allowed):
            errors.append(f"argument {name!r} must be of type {expected}")
            continue
        if "enum" in spec and value not in spec["enum"]:
            errors.append(f"argument {name!r} must be one of {spec['enum']}")
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            if "minimum" in spec and value < spec["minimum"]:
                errors.append(f"argument {name!r} must be >= {spec['minimum']}")
            if "maximum" in spec and value > spec["maximum"]:
                errors.append(f"argument {name!r} must be <= {spec['maximum']}")
    return errors


class ToolRegistry:
    """Named tools available to one agent run."""

    def __init__(self, tools: Iterable[Tool] = ()) -> None:
        self._tools: dict[str, Tool] = {}
        for tool in tools:
            self.register(tool)

    def register(self, tool: Tool) -> None:
        if tool.name in self._tools:
            raise ValueError(f"duplicate tool {tool.name!r}")
        self._tools[tool.name] = tool

    def names(self) -> list[str]:
        return list(self._tools)

    def get(self, name: str) -> Tool | None:
        return self._tools.get(name)

    def restrict(self, allowed: Iterable[str]) -> ToolRegistry:
        """Registry holding only ``allowed`` tools; every allowed tool must exist."""
        allowed = list(allowed)
        missing = [name for name in allowed if name not in self._tools]
        if missing:
            raise AgentSpecError(f"allowed tools not provided by the agent: {missing}")
        return ToolRegistry(self._tools[name] for name in allowed)

    def catalog(self) -> list[dict[str, Any]]:
        return [tool.catalog_entry() for tool in self._tools.values()]

    def execute(self, name: str, args: Any) -> tuple[Any, str | None]:
        """Run a tool; returns ``(result, None)`` or ``(None, error message)``, never raises."""
        tool = self._tools.get(name)
        if tool is None:
            return None, f"unknown tool {name!r}; available tools: {self.names()}"
        problems = check_args(tool.parameters, args)
        if problems:
            return None, f"bad arguments for {name}: {'; '.join(problems)}"
        try:
            return tool.function(**args), None
        except Exception as exc:  # tool failures become observations for the model
            return None, f"tool {name} failed: {type(exc).__name__}: {exc}"


class _ToolCall(BaseModel):
    model_config = ConfigDict(extra="ignore")
    action: Literal["tool"]
    tool: str
    args: dict[str, Any] = Field(default_factory=dict)


class _FinalAnswer(BaseModel):
    model_config = ConfigDict(extra="ignore")
    action: Literal["final"]
    output: dict[str, Any]


_ACTION = TypeAdapter(Annotated[_ToolCall | _FinalAnswer, Field(discriminator="action")])


@dataclass
class _Entry:
    """One transcript step; only tool-result bodies are shortened once they are old."""

    prefix: str
    body: str
    compactable: bool = False

    def text(self, shorten: bool = False, limit: int = OLD_OBSERVATION_CHARS) -> str:
        body = self.body
        if shorten and self.compactable and len(body) > limit:
            body = f"{body[:limit]}... [older observation shortened, {len(self.body)} chars; call the tool again if needed]"
        return self.prefix + body


def render_transcript(entries: list[_Entry], keep: int = KEEP_RECENT_OBSERVATIONS) -> list[str]:
    """Render entries, keeping the last ``keep`` compactable observations in full."""
    compactable = [i for i, e in enumerate(entries) if e.compactable]
    recent = set(compactable[-keep:]) if keep > 0 else set()
    return [e.text(shorten=e.compactable and i not in recent) for i, e in enumerate(entries)]


@dataclass
class AgentRunResult(Generic[OutputT]):
    output: OutputT
    steps: int
    tokens: int
    transcript: list[str] = field(default_factory=list)


def _to_text(value: Any) -> str:
    text = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False, default=str)
    if len(text) > MAX_OBSERVATION_CHARS:
        text = text[:MAX_OBSERVATION_CHARS] + f"... [truncated, {len(text)} chars in total]"
    return text


def _error_text(exc: Exception) -> str:
    if isinstance(exc, ValidationError):
        return "; ".join(f"{'.'.join(map(str, e['loc'])) or 'output'}: {e['msg']}" for e in exc.errors(include_input=False))
    return str(exc)


class Agent(ABC, Generic[OutputT]):
    """Subclasses set ``definition`` and ``output_model`` and implement ``build_goal`` and ``tools``."""

    definition: ClassVar[str]
    output_model: ClassVar[type[BaseModel]]
    max_retries: ClassVar[int] = 1  # corrective retries after a rejected final answer

    def __init__(
        self,
        llm: GuardedLLM,
        spec: AgentSpec | None = None,
        on_step: Callable[[dict[str, Any]], None] | None = None,
    ) -> None:
        self.llm = llm
        self.on_step = on_step
        self.spec = spec or load_agent_spec(self.definition)
        if self.spec.output_model != self.output_model.__name__:
            raise AgentSpecError(
                f"agent {self.spec.name}: definition expects {self.spec.output_model}, "
                f"class provides {self.output_model.__name__}"
            )
        self.protocol = load_protocol()

    @property
    def name(self) -> str:
        return self.spec.name

    @abstractmethod
    def build_goal(self, context: Mapping[str, Any]) -> str:
        """The task prompt: only masked or aggregate information."""

    @abstractmethod
    def tools(self, context: Mapping[str, Any]) -> ToolRegistry:
        """Every tool this agent can offer; the definition's allowed_tools selects from these."""

    def identifiers(self, context: Mapping[str, Any]) -> Iterable[str]:
        """Schema names (files, tables, columns) that must reach the model unmasked."""
        return ()

    def trusted_static(self, context: Mapping[str, Any]) -> Iterable[str]:
        """Pack-authored static text blocks in the goal that bypass masking (never data); logged as trusted."""
        return ()

    def validate(self, output: OutputT, context: Mapping[str, Any]) -> None:
        """Deterministic output checks; raise ``ValueError`` to reject the final answer."""

    def run(self, context: Mapping[str, Any]) -> AgentRunResult[OutputT]:
        tools = self.tools(context).restrict(self.spec.allowed_tools)
        return self.run_loop(self.build_goal(context), tools, self.spec.max_steps, context)

    def instructions_for(self, tools: ToolRegistry) -> str:
        return (
            f"{self.spec.instructions}\n\n{self.protocol}\n\n# Tools\n{json.dumps(tools.catalog())}\n\n"
            f"# Output schema (the value of \"output\" in the final answer)\n"
            f"{json.dumps(self.output_model.model_json_schema())}"
        )

    def _render(self, goal: str, transcript: list[str], step: int, budget: int) -> str:
        parts = [goal.strip(), "# Transcript", *(transcript or ["(no steps yet)"]), "# Next"]
        parts.append(f"Step {step} of {budget}. Reply with ONE JSON object: a tool call or the final answer.")
        if step == budget:
            parts.append("This is your last step: reply with the final answer now.")
        return "\n\n".join(parts)

    def _log_step(self, step: int, kind: str, outcome: str, tokens: int, **detail: Any) -> None:
        if self.on_step is not None:
            self.on_step({
                "step": step, "kind": kind, "outcome": outcome, "tokens": tokens,
                "total_tokens": self.llm.tokens_by_agent[self.name], **detail,
            })
        self.llm.ops.log_agent_action(
            self.llm.dsn, self.llm.run_id, self.name, "agent_step",
            {"step": step, "kind": kind, "tokens": tokens, **detail}, outcome,
        )

    def run_loop(
        self,
        goal: str,
        tools: ToolRegistry,
        max_steps: int,
        context: Mapping[str, Any] | None = None,
    ) -> AgentRunResult[OutputT]:
        """Drive the tool loop until an accepted final answer or the step budget is spent."""
        context = context or {}
        catalog = tools.catalog()
        names = {
            *self.identifiers(context),
            *tools.names(),
            *(p for entry in catalog for p in entry["parameters"].get("properties", {})),
            *schema_identifiers(self.output_model.model_json_schema()),
            "action", "tool", "args", "final", "output", "Transcript", "Next", "Goal",
        }
        instructions = self.instructions_for(tools)
        trusted = list(self.trusted_static(context))
        entries: list[_Entry] = []
        rejected: list[str] = []
        budget, step, error_counts = max_steps, 0, []
        start_tokens = self.llm.tokens_by_agent[self.name]

        def observe(header: str, reply_text: str, body: Any, compactable: bool = False) -> None:
            masked, _ = self.llm.mask(_to_text(body), names)
            entries.append(_Entry(f"## Step {step}\nYour reply: {reply_text}\n{header}: ", masked, compactable))

        while step < budget:
            step += 1
            before = self.llm.tokens_by_agent[self.name]
            reply = self.llm.complete(
                self._render(goal, render_transcript(entries), step, budget), self.name, names, instructions, log_action=False,
                trusted_static=trusted,
            )
            tokens = self.llm.tokens_by_agent[self.name] - before
            try:
                action = _ACTION.validate_python(extract_json_object(reply))
            except ValueError as exc:
                error = f"reply is not a valid action object: {_error_text(exc)}"
                observe("Observation (protocol error)", _to_text(reply.strip())[:500], {"error": error})
                self._log_step(step, "protocol_error", "error", tokens, error=error[:500])
                continue
            reply_text = json.dumps(action.model_dump(), ensure_ascii=False)

            if isinstance(action, _ToolCall):
                result, error = tools.execute(action.tool, action.args)
                masked_args, _ = self.llm.mask(json.dumps(action.args, ensure_ascii=False), names)
                observe(f"Observation ({action.tool})", reply_text, {"error": error} if error else result,
                        compactable=error is None)
                self._log_step(
                    step, "tool", "error" if error else "ok", tokens,
                    tool=action.tool, args=masked_args[:MAX_LOGGED_ARGS_CHARS], **({"error": error} if error else {}),
                )
                continue

            try:
                output = self.output_model.model_validate(action.output)
                self.validate(output, context)
            except ValueError as exc:
                error = _error_text(exc)[:2000]
                self._log_step(step, "final", "rejected", tokens, error=error)
                rejected.append(self.llm.mask(json.dumps(action.output, ensure_ascii=False), names)[0])
                count = getattr(exc, "problem_count", None) or error.count("; ") + 1
                # Stop when retries are used up, or early when the fix is not making progress.
                if len(error_counts) >= self.max_retries or (error_counts and count >= error_counts[-1]):
                    raise attach_debug(
                        AgentOutputError(f"{self.name}: final answer still invalid after retry: {error}"),
                        [e.text() for e in entries], rejected,
                    ) from exc
                error_counts.append(count)
                budget = max(budget, step + 1)
                observe("Observation (final answer rejected)", reply_text[:1500], {"error": error})
                continue
            self._log_step(step, "final", "ok", tokens)
            total = self.llm.tokens_by_agent[self.name] - start_tokens
            return AgentRunResult(output, step, total, [e.text() for e in entries])  # type: ignore[arg-type]

        self._log_step(step, "step_limit", "error", 0)
        raise attach_debug(
            AgentStepLimitError(f"{self.name}: no accepted final answer within {budget} steps"),
            [e.text() for e in entries], rejected,
        )
