"""Code Generator, Test Generator and Healer agents for the Bronze loop.

The Code Generator never sees tests; the Test Generator never sees code; the Healer sees code and a diagnosis but can
only return code. Instructions live in ``definitions/{code_generator,test_generator,healer}.md``; the Bronze contract
is shared, pack-independent static text (sent unmasked and flagged ``trusted_static`` in the audit log).
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping
from typing import Any

from pydantic import BaseModel

from pipelineiq.agents.base import Agent, ToolRegistry
from pipelineiq.agents.profiler_agent import ProfileTools, _identifiers
from pipelineiq.codegen.contract import BRONZE_CONTRACT, LINEAGE
from pipelineiq.codegen.static_check import check_code

MAX_DIAGNOSIS_CHARS = 3000
_WORD = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


class CodeOutput(BaseModel):
    code: str
    notes: str = ""


class TestOutput(BaseModel):
    __test__ = False  # not a pytest class
    tests: str


def table_brief(table: Mapping[str, Any]) -> str:
    return json.dumps(table, ensure_ascii=False, indent=1)


class _BronzeAgent:
    """Shared plumbing: the contract is trusted static text; schema names reach the model unmasked."""

    def trusted_static(self, context: Mapping[str, Any]) -> Iterable[str]:
        return [BRONZE_CONTRACT]

    def identifiers(self, context: Mapping[str, Any]) -> Iterable[str]:
        names: set[str] = {*LINEAGE, "load_bronze", "source_path", "table", "ctx", "pyarrow", "bronze", "landed"}
        names.update(context["table"].get("columns", []))
        names.update(re.findall(r"[A-Za-z_][A-Za-z0-9_\[\]\.]*", json.dumps(context["table"].get("structure", {}))))
        if context.get("profile"):
            names |= _identifiers(context["profile"])
        return names


class CodeGeneratorAgent(_BronzeAgent, Agent[CodeOutput]):
    definition = "code_generator"
    output_model = CodeOutput

    def build_goal(self, context: Mapping[str, Any]) -> str:
        return (f"{BRONZE_CONTRACT}\n# Table descriptor (the `table` argument at run time)\n{table_brief(context['table'])}\n\n"
                "# Goal\nWrite the Bronze loader module for this table.")

    def tools(self, context: Mapping[str, Any]) -> ToolRegistry:
        return ProfileTools(context["profile"]).registry()


class TestGeneratorAgent(_BronzeAgent, Agent[TestOutput]):
    __test__ = False  # not a pytest class
    definition = "test_generator"
    output_model = TestOutput

    def build_goal(self, context: Mapping[str, Any]) -> str:
        facts = context["facts"]
        summary = {"file_name": facts["file_name"], "row_count": facts["row_count"], "columns": facts["columns"],
                   "first_locators": facts["locators"][:3], "last_locators": facts["locators"][-2:],
                   "sample_size": len(facts["sample"])}
        failure = context.get("feedback")
        return (f"{BRONZE_CONTRACT}\n# Table descriptor\n{table_brief(context['table'])}\n\n# Landing facts\n"
                f"{json.dumps(summary, ensure_ascii=False)}\n\n"
                + (f"# Your previous tests failed against the expected output\n{failure}\n\n" if failure else "")
                + "# Goal\nWrite the pytest module for this table's Bronze output.")

    def tools(self, context: Mapping[str, Any]) -> ToolRegistry:
        return ToolRegistry()

    def identifiers(self, context: Mapping[str, Any]) -> Iterable[str]:
        return {*super().identifiers(context), *context["facts"]["columns"], context["facts"]["file_name"]}

    def validate(self, output: TestOutput, context: Mapping[str, Any]) -> None:
        problems = [str(v) for v in check_code(output.tests, entrypoint=False, tests=True)]
        if not re.search(r"^def test_\w+\(", output.tests, re.MULTILINE):
            problems.append("no test function (def test_...) found")
        for fixture in ("bronze", "landed"):
            if not re.search(rf"\b{fixture}\b", output.tests):
                problems.append(f"the tests never use the {fixture} fixture")
        if problems:
            raise ValueError("; ".join(problems))


class HealerAgent(_BronzeAgent, Agent[CodeOutput]):
    definition = "healer"
    output_model = CodeOutput

    def build_goal(self, context: Mapping[str, Any]) -> str:
        return (f"{BRONZE_CONTRACT}\n# Table descriptor\n{table_brief(context['table'])}\n\n"
                f"# Current code (attempt {context['attempt']})\n{context['code']}\n\n"
                f"# Diagnosis\n{context['diagnosis'][:MAX_DIAGNOSIS_CHARS]}\n\n"
                "# Goal\nReturn the complete corrected module.")

    def tools(self, context: Mapping[str, Any]) -> ToolRegistry:
        return ToolRegistry()

    def identifiers(self, context: Mapping[str, Any]) -> Iterable[str]:
        # The code is the model's own output (derived from masked inputs): its words are not data.
        return {*super().identifiers(context), *_WORD.findall(context["code"])}
