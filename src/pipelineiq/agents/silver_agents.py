"""Silver Code Generator, Test Generator and Healer agents (same roles and blindness rules as the Bronze ones).

The Code Generator never sees tests; the Test Generator never sees code; the Healer sees code and a diagnosis but can
only return code. The Silver contract and the per-entity plan are built by code from pack-authored and spec text and
contain no data values: both are sent as ``trusted_static`` (unmasked, flagged in the audit log).
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping
from typing import Any

from pipelineiq.agents.base import Agent, ToolRegistry
from pipelineiq.agents.codegen_agents import MAX_DIAGNOSIS_CHARS, CodeOutput, TestOutput
from pipelineiq.agents.profiler_agent import ProfileTools, _identifiers
from pipelineiq.codegen.silver_contract import INPUT_SEQ, MASKED_PREFIX, SILVER_CONTRACT
from pipelineiq.codegen.silver_plan import plan_words
from pipelineiq.codegen.static_check import check_code

_WORD = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def plan_text(plan: Mapping[str, Any]) -> str:
    return json.dumps(plan, ensure_ascii=False, indent=1)


class _SilverAgent:
    def trusted_static(self, context: Mapping[str, Any]) -> Iterable[str]:
        return [SILVER_CONTRACT, plan_text(context["plan"])]

    def identifiers(self, context: Mapping[str, Any]) -> Iterable[str]:
        names: set[str] = {"transform_silver", "inputs", "refs", "plan", "ctx", "silver", "quarantine", "silver_rerun",
                           "quarantine_rerun", "pyarrow", INPUT_SEQ, MASKED_PREFIX, "flags", "raw_values", "rule_ids",
                           "reason_code", "record_ref", "source_table"}
        names |= plan_words(context["plan"])
        if context.get("profile"):
            names |= _identifiers(context["profile"])
        return names


class SilverCodeGeneratorAgent(_SilverAgent, Agent[CodeOutput]):
    definition = "silver_code_generator"
    output_model = CodeOutput

    def build_goal(self, context: Mapping[str, Any]) -> str:
        return (f"{SILVER_CONTRACT}\n# Entity plan\n{plan_text(context['plan'])}\n\n"
                f"# Goal\nWrite the Silver transform module for entity {context['plan']['entity']}.")

    def tools(self, context: Mapping[str, Any]) -> ToolRegistry:
        return ProfileTools(context["profile"]).registry()


class SilverTestGeneratorAgent(_SilverAgent, Agent[TestOutput]):
    __test__ = False  # not a pytest class
    definition = "silver_test_generator"
    output_model = TestOutput

    def build_goal(self, context: Mapping[str, Any]) -> str:
        failure = context.get("feedback")
        return (f"{SILVER_CONTRACT}\n# Entity plan\n{plan_text(context['plan'])}\n\n"
                + (f"# Your previous tests were rejected\n{failure}\n\n" if failure else "")
                + f"# Goal\nWrite the pytest module for the Silver output of entity {context['plan']['entity']}.")

    def tools(self, context: Mapping[str, Any]) -> ToolRegistry:
        return ToolRegistry()

    def validate(self, output: TestOutput, context: Mapping[str, Any]) -> None:
        problems = [str(v) for v in check_code(output.tests, entrypoint=False, tests=True, silver=True)]
        if not re.search(r"^def test_\w+\(", output.tests, re.MULTILINE):
            problems.append("no test function (def test_...) found")
        for fixture in ("inputs", "plan", "silver", "quarantine", "silver_rerun"):
            if not re.search(rf"\b{fixture}\b", output.tests):
                problems.append(f"the tests never use the {fixture} fixture")
        if problems:
            raise ValueError("; ".join(problems))


class SilverHealerAgent(_SilverAgent, Agent[CodeOutput]):
    definition = "silver_healer"
    output_model = CodeOutput

    def build_goal(self, context: Mapping[str, Any]) -> str:
        return (f"{SILVER_CONTRACT}\n# Entity plan\n{plan_text(context['plan'])}\n\n"
                f"# Current code (attempt {context['attempt']})\n{context['code']}\n\n"
                f"# Diagnosis\n{context['diagnosis'][:MAX_DIAGNOSIS_CHARS]}\n\n"
                "# Goal\nReturn the complete corrected module.")

    def tools(self, context: Mapping[str, Any]) -> ToolRegistry:
        return ToolRegistry()

    def identifiers(self, context: Mapping[str, Any]) -> Iterable[str]:
        # The code is the model's own output (derived from masked inputs): its words are not data.
        return {*super().identifiers(context), *_WORD.findall(context["code"])}
