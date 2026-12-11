"""Agent definition files: ``definitions/<agent>.md`` with YAML front matter and markdown instructions.

Front matter keys: name, purpose, allowed_tools, output_model, max_steps. The markdown body is the
agent's instructions. ``_protocol.md`` holds the shared tool-loop protocol text.
"""

from __future__ import annotations

import re
from pathlib import Path

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

DEFINITIONS_DIR = Path(__file__).resolve().parent / "definitions"
PROTOCOL_FILE = "_protocol.md"
_FRONT_MATTER = re.compile(r"\A---[ \t]*\r?\n(.*?)\r?\n---[ \t]*\r?\n(.*)\Z", re.DOTALL)
_IDENTIFIER = r"^[a-z][a-z0-9_]*$"


class AgentSpecError(ValueError):
    """Raised when an agent definition file is missing or invalid."""


class AgentSpec(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    name: str = Field(pattern=_IDENTIFIER)
    purpose: str = Field(min_length=1)
    allowed_tools: tuple[str, ...]
    output_model: str = Field(pattern=r"^[A-Za-z_][A-Za-z0-9_]*$")
    max_steps: int = Field(ge=1, le=100)
    instructions: str = Field(min_length=1)

    @field_validator("allowed_tools")
    @classmethod
    def _tool_names(cls, tools: tuple[str, ...]) -> tuple[str, ...]:
        bad = [t for t in tools if not re.match(_IDENTIFIER, t)]
        if bad:
            raise ValueError(f"invalid tool names {bad}")
        if len(set(tools)) != len(tools):
            raise ValueError("allowed_tools contains duplicates")
        return tools

    @field_validator("instructions")
    @classmethod
    def _non_blank(cls, text: str) -> str:
        if not text.strip():
            raise ValueError("instructions body is empty")
        return text.strip()


def parse_agent_spec(text: str, source: str = "<string>") -> AgentSpec:
    """Parse a definition document (front matter + markdown body)."""
    match = _FRONT_MATTER.match(text)
    if not match:
        raise AgentSpecError(f"{source}: missing YAML front matter delimited by '---' lines")
    try:
        meta = yaml.safe_load(match.group(1))
    except yaml.YAMLError as exc:
        raise AgentSpecError(f"{source}: invalid front matter YAML: {exc}") from exc
    if not isinstance(meta, dict):
        raise AgentSpecError(f"{source}: front matter must be a mapping")
    if "instructions" in meta:
        raise AgentSpecError(f"{source}: instructions belong in the markdown body, not the front matter")
    try:
        return AgentSpec.model_validate({**meta, "instructions": match.group(2)})
    except ValidationError as exc:
        problems = "; ".join(f"{'.'.join(map(str, e['loc']))}: {e['msg']}" for e in exc.errors())
        raise AgentSpecError(f"{source}: {problems}") from exc


def load_agent_spec(name: str, definitions_dir: Path = DEFINITIONS_DIR) -> AgentSpec:
    """Load ``<definitions_dir>/<name>.md``; the front-matter name must match the file name."""
    path = definitions_dir / f"{name}.md"
    if not path.is_file():
        raise AgentSpecError(f"agent definition not found: {path}")
    spec = parse_agent_spec(path.read_text(encoding="utf-8"), str(path))
    if spec.name != name:
        raise AgentSpecError(f"{path}: front matter name {spec.name!r} does not match file name {name!r}")
    return spec


def load_protocol(definitions_dir: Path = DEFINITIONS_DIR) -> str:
    """Shared tool-loop protocol text."""
    path = definitions_dir / PROTOCOL_FILE
    if not path.is_file():
        raise AgentSpecError(f"protocol file not found: {path}")
    return path.read_text(encoding="utf-8").strip()
