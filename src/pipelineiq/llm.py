"""Thin LLM client over the OpenAI v1 Responses API (Azure Foundry)."""

from __future__ import annotations

import json
import re
from collections.abc import Sequence
from typing import Any

from pipelineiq.credentials import LLMCredentials, load_llm_credentials

_FENCE_RE = re.compile(r"```[a-zA-Z0-9_-]*\s*\n?(.*?)```", re.DOTALL)


class LLMError(RuntimeError):
    """Raised when an LLM call fails or returns unusable output."""


def extract_json_object(text: str) -> dict[str, Any]:
    """Parse the first JSON object in ``text``, ignoring code fences and surrounding prose."""
    candidates: list[str] = [m.group(1) for m in _FENCE_RE.finditer(text)] + [text]
    decoder = json.JSONDecoder()
    for candidate in candidates:
        start = candidate.find("{")
        while start != -1:
            try:
                value, _ = decoder.raw_decode(candidate, start)
            except json.JSONDecodeError:
                start = candidate.find("{", start + 1)
                continue
            if isinstance(value, dict):
                return value
            start = candidate.find("{", start + 1)
    raise ValueError("no JSON object found in model output")


class LLMClient:
    """Wraps ``openai.OpenAI`` and tracks call count and token usage."""

    def __init__(self, credentials: LLMCredentials | None = None, client: Any | None = None) -> None:
        self.credentials = credentials or load_llm_credentials()
        if client is None:
            from openai import OpenAI

            client = OpenAI(base_url=self.credentials.base_url, api_key=self.credentials.api_key)
        self._client = client
        self.call_count = 0
        self.total_tokens = 0

    @property
    def model(self) -> str:
        return self.credentials.model

    def complete(self, prompt: str, instructions: str | None = None) -> str:
        """Send one prompt and return the reply text."""
        kwargs: dict[str, Any] = {"model": self.model, "input": prompt}
        if instructions:
            kwargs["instructions"] = instructions
        self.call_count += 1
        try:
            reply = self._client.responses.create(**kwargs)
        except Exception as exc:
            raise LLMError(f"LLM call failed ({type(exc).__name__}): {exc}") from exc
        usage = getattr(reply, "usage", None)
        self.total_tokens += int(getattr(usage, "total_tokens", 0) or 0)
        text = getattr(reply, "output_text", None)
        if not text or not text.strip():
            raise LLMError("LLM returned an empty response.")
        return text

    def complete_json(
        self,
        prompt: str,
        required_keys: Sequence[str] = (),
        attempts: int = 2,
        instructions: str | None = None,
    ) -> dict[str, Any]:
        """Return a JSON object from the model, retrying with a corrective message on bad output."""
        if attempts < 1:
            raise ValueError("attempts must be >= 1")
        current = prompt
        last_error = ""
        for _ in range(attempts):
            text = self.complete(current, instructions=instructions)
            try:
                data = extract_json_object(text)
                missing = [key for key in required_keys if key not in data]
                if missing:
                    raise ValueError(f"missing required keys {missing}")
                return data
            except ValueError as exc:
                last_error = str(exc)
                current = (
                    f"{prompt}\n\nYour previous reply was invalid: {last_error}. "
                    "Reply with ONLY a single valid JSON object, no code fences or prose"
                    + (f", containing the keys {list(required_keys)}." if required_keys else ".")
                )
        raise LLMError(f"LLM did not return valid JSON after {attempts} attempt(s): {last_error}")
