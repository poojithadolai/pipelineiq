"""Agent base class: instructions + output model + a guarded LLM. Plain Python, no framework.

Agents receive only masked or aggregate inputs (profiles, rule packs, Gold aggregates); the
GuardedLLM masks every prompt again before it leaves the process.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Iterable, Mapping
from typing import Any, ClassVar, Generic

from pipelineiq.guarded_llm import GuardedLLM, OutputT


class Agent(ABC, Generic[OutputT]):
    """Subclasses set ``name``, ``instructions`` and ``output_model`` and implement ``build_prompt``."""

    name: ClassVar[str]
    instructions: ClassVar[str]
    output_model: ClassVar[type[Any]]

    def __init__(self, llm: GuardedLLM) -> None:
        self.llm = llm

    @abstractmethod
    def build_prompt(self, context: Mapping[str, Any]) -> str:
        """Render the user prompt from the context."""

    def identifiers(self, context: Mapping[str, Any]) -> Iterable[str]:
        """Schema names (files, tables, columns) that must reach the model unmasked."""
        return ()

    def validate(self, output: OutputT, context: Mapping[str, Any]) -> None:
        """Deterministic output checks; raise ``ValueError`` to trigger the single retry."""

    def run(self, context: Mapping[str, Any]) -> OutputT:
        return self.llm.complete_json(
            self.build_prompt(context),
            agent=self.name,
            output_model=self.output_model,
            identifiers=self.identifiers(context),
            instructions=self.instructions,
            validate=lambda output: self.validate(output, context),
        )
