"""Gold Code Generator, Test Generator and Healer agents (same roles and blindness rules as the Silver ones).

The Code Generator never sees tests or any answer key; the Test Generator never sees code; the Healer sees code and a
diagnosis but can only return code. The Gold contract and the per-output plan are built by code from platform and pack
text (no data values) and are sent as ``trusted_static``. Data reaches the Code Generator only through its sample tool,
whose results are masked like every observation.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping
from typing import Any

from pipelineiq.agents.base import Agent, Tool, ToolRegistry
from pipelineiq.agents.codegen_agents import MAX_DIAGNOSIS_CHARS, CodeOutput, TestOutput
from pipelineiq.codegen.gold_contract import GOLD_CONTRACT
from pipelineiq.codegen.gold_plan import plan_words
from pipelineiq.codegen.static_check import check_code

_WORD = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
MAX_SAMPLE_ROWS = 25


def plan_text(plan: Mapping[str, Any]) -> str:
    return json.dumps(plan, ensure_ascii=False, indent=1)


def sample_tools(inputs: Mapping[str, Any]) -> ToolRegistry:
    """Read-only views of the Gold inputs (silver rows, masked again as observations)."""

    def list_inputs() -> list[dict[str, Any]]:
        return [{"name": n, "rows": t.num_rows, "columns": t.column_names} for n, t in inputs.items()]

    def get_input_sample(name: str, n: int = 5) -> list[dict[str, Any]]:
        if name not in inputs:
            raise ValueError(f"unknown input {name!r}; use one of {list(inputs)}")
        rows = inputs[name].slice(0, min(max(n, 1), MAX_SAMPLE_ROWS)).to_pylist()
        return json.loads(json.dumps(rows, default=str))

    return ToolRegistry([
        Tool("list_inputs", "Every input table with its row count and columns.",
             {"type": "object", "properties": {}}, list_inputs),
        Tool("get_input_sample", f"The first n rows (at most {MAX_SAMPLE_ROWS}) of one input table, masked.",
             {"type": "object", "properties": {"name": {"type": "string"},
                                               "n": {"type": "integer", "minimum": 1, "maximum": MAX_SAMPLE_ROWS}},
              "required": ["name"]}, get_input_sample),
    ])


class _GoldAgent:
    def trusted_static(self, context: Mapping[str, Any]) -> Iterable[str]:
        return [GOLD_CONTRACT, plan_text(context["plan"])]

    def identifiers(self, context: Mapping[str, Any]) -> Iterable[str]:
        names: set[str] = {"transform_gold", "inputs", "plan", "ctx", "gold", "gold_rerun", "pyarrow", "zoneinfo",
                           "record_ref", "source_table", "reason_code", "flags"}
        return names | plan_words(context["plan"])


class GoldCodeGeneratorAgent(_GoldAgent, Agent[CodeOutput]):
    definition = "gold_code_generator"
    output_model = CodeOutput

    def build_goal(self, context: Mapping[str, Any]) -> str:
        return (f"{GOLD_CONTRACT}\n# Output plan\n{plan_text(context['plan'])}\n\n"
                f"# Goal\nWrite the Gold transform module for output {context['plan']['name']}.")

    def tools(self, context: Mapping[str, Any]) -> ToolRegistry:
        return sample_tools(context.get("inputs") or {})


class GoldTestGeneratorAgent(_GoldAgent, Agent[TestOutput]):
    __test__ = False  # not a pytest class
    definition = "gold_test_generator"
    output_model = TestOutput

    def build_goal(self, context: Mapping[str, Any]) -> str:
        failure = context.get("feedback")
        return (f"{GOLD_CONTRACT}\n# Output plan\n{plan_text(context['plan'])}\n\n"
                + (f"# Your previous tests were rejected\n{failure}\n\n" if failure else "")
                + f"# Goal\nWrite the pytest module for the Gold output {context['plan']['name']}.")

    def tools(self, context: Mapping[str, Any]) -> ToolRegistry:
        return ToolRegistry()

    def validate(self, output: TestOutput, context: Mapping[str, Any]) -> None:
        problems = [str(v) for v in check_code(output.tests, entrypoint=False, tests=True, gold=True)]
        if not re.search(r"^def test_\w+\(", output.tests, re.MULTILINE):
            problems.append("no test function (def test_...) found")
        for fixture in ("inputs", "plan", "gold", "gold_rerun"):
            if not re.search(rf"\b{fixture}\b", output.tests):
                problems.append(f"the tests never use the {fixture} fixture")
        if problems:
            raise ValueError("; ".join(problems))


class GoldHealerAgent(_GoldAgent, Agent[CodeOutput]):
    definition = "gold_healer"
    output_model = CodeOutput

    def build_goal(self, context: Mapping[str, Any]) -> str:
        return (f"{GOLD_CONTRACT}\n# Output plan\n{plan_text(context['plan'])}\n\n"
                f"# Current code (attempt {context['attempt']})\n{context['code']}\n\n"
                f"# Diagnosis\n{context['diagnosis'][:MAX_DIAGNOSIS_CHARS]}\n\n"
                "# Goal\nReturn the complete corrected module.")

    def tools(self, context: Mapping[str, Any]) -> ToolRegistry:
        return ToolRegistry()

    def identifiers(self, context: Mapping[str, Any]) -> Iterable[str]:
        # The code is the model's own output (derived from masked inputs): its words are not data.
        return {*super().identifiers(context), *_WORD.findall(context["code"])}
