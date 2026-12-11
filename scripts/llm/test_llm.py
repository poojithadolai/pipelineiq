"""LLM connectivity check: one plain completion and one JSON completion.

Usage: source scripts/env.sh && python scripts/llm/test_llm.py
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from pipelineiq.credentials import CredentialsError  # noqa: E402
from pipelineiq.llm import LLMClient, LLMError  # noqa: E402


def main() -> int:
    try:
        client = LLMClient()
        print(f"model: {client.model}  base_url: {client.credentials.base_url}")

        text = client.complete("Reply with exactly the word OK.")
        print(f"basic test reply: {text.strip()!r}")
        if "ok" not in text.lower():
            print("FAIL: basic test did not return OK")
            return 1

        data = client.complete_json(
            'Return a JSON object with keys "status" (value "ok") and "sum" (value of 2+3).',
            required_keys=("status", "sum"),
        )
        print(f"json test reply: {data}")
    except (CredentialsError, LLMError) as exc:
        print(f"FAIL: {exc}")
        return 1

    print(f"PASS  calls={client.call_count} total_tokens={client.total_tokens}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
