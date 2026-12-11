"""Guarded LLM: every prompt is masked before it is sent, logged, and validated on the way back.

Schema identifiers (file, table and column names the caller supplies, plus the field names and
enum values of the expected output schema) are swapped for opaque tokens before masking and
restored afterwards, so they reach the model intact while data values are masked.
"""

from __future__ import annotations

import json
import re
from collections import Counter
from collections.abc import Callable, Iterable
from typing import Any, Protocol, TypeVar

from pydantic import BaseModel, ValidationError

from pipelineiq import ops_store
from pipelineiq.llm import LLMError, extract_json_object
from pipelineiq.masking import MaskResult

OutputT = TypeVar("OutputT", bound=BaseModel)
TOKEN_PREFIXES = ("IDENT", "QXZ", "ZZID")  # placeholder styles tried in turn; the NER may mistake one for a name
_TOKEN_RE = re.compile(r"(?:IDENT|QXZ|ZZID)\d{4}")
_TRUSTED_RE = re.compile(r"TRUSTEDBLOCK\d{4}")
_KEEP_RE = re.compile(r"(?:IDENT|QXZ|ZZID|TRUSTEDBLOCK)\d{4}")  # platform placeholders: never data
MAX_ERROR_CHARS = 2000


class AgentOutputError(RuntimeError):
    """Raised when the model's output is still invalid after the single retry."""


class LLMLike(Protocol):
    total_tokens: int

    @property
    def model(self) -> str: ...

    def complete(self, prompt: str, instructions: str | None = None) -> str: ...


class GateLike(Protocol):
    def mask_text(self, text: str | None) -> MaskResult: ...


def schema_identifiers(schema: Any) -> set[str]:
    """Property names, enum values and definition names of a JSON schema."""
    found: set[str] = set()

    def walk(node: Any) -> None:
        if isinstance(node, dict):
            for key, value in node.items():
                if key in ("properties", "$defs") and isinstance(value, dict):
                    found.update(value)
                if key == "enum" and isinstance(value, list):
                    found.update(str(v) for v in value)
                walk(value)
        elif isinstance(node, list):
            for item in node:
                walk(item)

    walk(schema)
    return found


def _describe_error(exc: Exception) -> str:
    if isinstance(exc, ValidationError):
        text = "; ".join(
            f"{'.'.join(map(str, e['loc'])) or 'output'}: {e['msg']}" for e in exc.errors(include_input=False)
        )
    else:
        text = str(exc)
    return text[:MAX_ERROR_CHARS]


class GuardedLLM:
    """Wraps an LLM client with masking, prompt/action audit logging and output validation."""

    def __init__(self, client: LLMLike, gate: GateLike, run_id: str, dsn: str, ops: Any = ops_store) -> None:
        self.client = client
        self.gate = gate
        self.run_id = run_id
        self.dsn = dsn
        self.ops = ops
        self.tokens_by_agent: Counter[str] = Counter()

    @staticmethod
    def _protect(text: str, identifiers: Iterable[str], prefix: str = "IDENT") -> tuple[str, dict[str, str]]:
        ordered = sorted({i for i in identifiers if i}, key=lambda name: (-len(name), name))  # deterministic
        if not ordered:
            return text, {}
        tokens = {name: f"{prefix}{n:04d}" for n, name in enumerate(ordered)}
        pattern = re.compile(r"(?<!\w)(?:" + "|".join(re.escape(n) for n in ordered) + r")(?!\w)")
        protected = pattern.sub(lambda m: tokens[m.group(0)], text)
        return protected, {token: name for name, token in tokens.items()}

    @staticmethod
    def _set_aside(text: str, trusted: Iterable[str]) -> tuple[str, dict[str, str]]:
        """Swap each trusted static block present in ``text`` for a placeholder the masking gate leaves alone."""
        blocks = sorted({b for b in trusted if b and b.strip() and b in text}, key=len, reverse=True)
        restore: dict[str, str] = {}
        for n, block in enumerate(blocks):
            token = f"TRUSTEDBLOCK{n:04d}"
            text = text.replace(block, token)
            restore[token] = block
        return text, restore

    def mask(
        self, text: str, identifiers: Iterable[str] = (), trusted_static: Iterable[str] = ()
    ) -> tuple[str, dict[str, int]]:
        """Mask ``text`` while keeping ``identifiers`` and trusted static blocks intact.

        Trusted static blocks are pack-authored text (domain brief, rule pack summary): they bypass masking
        and are never data. Returns the masked text and entity counts.
        """
        text, kept = self._set_aside(text, trusted_static)
        identifiers = list(identifiers)
        for prefix in TOKEN_PREFIXES:
            protected, restore = self._protect(text, identifiers, prefix)
            result = self.gate.mask_text(protected, keep=_KEEP_RE)
            lost = [t for t in (*restore, *kept) if t in protected and t not in (result.text or "")]
            if not lost:  # every placeholder survived the gate; otherwise retry with another placeholder style
                break
        masked = _TOKEN_RE.sub(lambda m: restore.get(m.group(0), m.group(0)), result.text or "")
        masked = _TRUSTED_RE.sub(lambda m: kept.get(m.group(0), m.group(0)), masked)
        return masked, dict(result.entity_counts)

    def complete(
        self,
        prompt: str,
        agent: str,
        identifiers: Iterable[str] = (),
        instructions: str | None = None,
        log_action: bool = True,
        trusted_static: Iterable[str] = (),
    ) -> str:
        """Mask, log and send one prompt; return the reply text.

        ``log_action=False`` lets a caller (the agent tool loop) log its own richer step record.
        """
        names = list(identifiers)
        blocks = [b for b in trusted_static if b and b.strip()]
        masked_prompt, counts = self.mask(prompt, names, blocks)
        used_trusted = any(b in prompt for b in blocks)
        masked_instructions: str | None = None
        if instructions:
            masked_instructions, instruction_counts = self.mask(instructions, names)
            counts = dict(Counter(counts) + Counter(instruction_counts))
        logged = masked_prompt if masked_instructions is None else f"{masked_instructions}\n\n{masked_prompt}"
        self.ops.log_prompt(self.dsn, self.run_id, agent, logged, counts, trusted_static=used_trusted)

        before = self.client.total_tokens
        try:
            reply = self.client.complete(masked_prompt, instructions=masked_instructions)
        except LLMError as exc:
            self.ops.log_agent_action(
                self.dsn, self.run_id, agent, "llm_call", {"error": str(exc)[:500]}, "error"
            )
            raise
        tokens = self.client.total_tokens - before
        self.tokens_by_agent[agent] += tokens
        if log_action:
            self.ops.log_agent_action(
                self.dsn, self.run_id, agent, "llm_call",
                {"tokens": tokens, "model": self.client.model, "masked_entities": sum(counts.values())}, "ok",
            )
        return reply

    def complete_json(
        self,
        prompt: str,
        agent: str,
        output_model: type[OutputT],
        identifiers: Iterable[str] = (),
        instructions: str | None = None,
        validate: Callable[[OutputT], None] | None = None,
    ) -> OutputT:
        """Return a validated ``output_model``; one retry with the error appended, then raise.

        ``validate`` runs extra deterministic checks and signals failure by raising ``ValueError``.
        """
        schema = output_model.model_json_schema()
        names = {*identifiers, *schema_identifiers(schema)}
        full_instructions = (
            f"{instructions or ''}\n\nReply with ONLY one JSON object (no prose, no code fences) "
            f"conforming to this JSON schema:\n{json.dumps(schema)}"
        ).strip()
        current = prompt
        error = ""
        for attempt in (1, 2):
            reply = self.complete(current, agent, names, full_instructions)
            try:
                result = output_model.model_validate(extract_json_object(reply))
                if validate is not None:
                    validate(result)
                return result
            except ValueError as exc:
                error = _describe_error(exc)
                self.ops.log_agent_action(
                    self.dsn, self.run_id, agent, "validate_output", {"attempt": attempt, "error": error},
                    "rejected",
                )
                current = (
                    f"{prompt}\n\nYour previous reply was rejected: {error}\n"
                    "Fix these problems and reply again with ONLY the corrected JSON object."
                )
        raise AgentOutputError(f"{agent}: output still invalid after retry: {error}")
