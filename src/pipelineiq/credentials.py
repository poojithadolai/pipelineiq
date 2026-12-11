"""LLM credentials loader: HashiCorp Vault KV v2 with an explicit env fallback."""

from __future__ import annotations

import os
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any

VAULT_MOUNT = "secret"
VAULT_PATH = "llm"
REQUIRED_KEYS = ("endpoint", "api_key", "model")


class CredentialsError(RuntimeError):
    """Raised when LLM credentials cannot be loaded."""


@dataclass(frozen=True)
class LLMCredentials:
    """Azure Foundry credentials. The API key never appears in repr."""

    endpoint: str
    api_key: str = field(repr=False)
    model: str

    @property
    def base_url(self) -> str:
        """OpenAI v1 base URL derived from the Foundry endpoint."""
        return self.endpoint.rstrip("/") + "/openai/v1/"


def _default_vault_client(url: str, token: str) -> Any:
    import hvac

    return hvac.Client(url=url, token=token)


def _from_vault(env: Mapping[str, str], client_factory: Callable[[str, str], Any]) -> dict[str, Any]:
    url = env.get("VAULT_ADDR", "").strip()
    token = env.get("VAULT_TOKEN", "").strip()
    missing = [name for name, value in (("VAULT_ADDR", url), ("VAULT_TOKEN", token)) if not value]
    if missing:
        raise CredentialsError(
            f"Vault backend selected but {', '.join(missing)} not set. "
            "Run `source scripts/env.sh` or set PIPELINEIQ_SECRETS_BACKEND=env."
        )
    try:
        client = client_factory(url, token)
        if not client.is_authenticated():
            raise CredentialsError(f"Vault at {url} rejected VAULT_TOKEN (not authenticated).")
        response = client.secrets.kv.v2.read_secret_version(
            path=VAULT_PATH, mount_point=VAULT_MOUNT, raise_on_deleted_version=True
        )
    except CredentialsError:
        raise
    except Exception as exc:  # hvac / requests errors; never echo the token
        raise CredentialsError(
            f"Could not read Vault secret {VAULT_MOUNT}/{VAULT_PATH} at {url}: {type(exc).__name__}: {exc}"
        ) from exc
    try:
        return dict(response["data"]["data"])
    except (KeyError, TypeError) as exc:
        raise CredentialsError(f"Unexpected Vault response shape for {VAULT_MOUNT}/{VAULT_PATH}.") from exc


def _from_env(env: Mapping[str, str]) -> dict[str, Any]:
    return {
        "endpoint": env.get("AZURE_OPENAI_ENDPOINT", ""),
        "api_key": env.get("AZURE_OPENAI_API_KEY", ""),
        "model": env.get("AZURE_OPENAI_DEPLOYMENT") or env.get("AZURE_OPENAI_MODEL", ""),
    }


def load_llm_credentials(
    env: Mapping[str, str] | None = None,
    vault_client_factory: Callable[[str, str], Any] | None = None,
) -> LLMCredentials:
    """Load LLM credentials from Vault (default) or AZURE_OPENAI_* env vars.

    The env fallback is used only when PIPELINEIQ_SECRETS_BACKEND=env.
    """
    env = os.environ if env is None else env
    backend = env.get("PIPELINEIQ_SECRETS_BACKEND", "vault").strip().lower() or "vault"
    if backend == "vault":
        data = _from_vault(env, vault_client_factory or _default_vault_client)
        source = f"Vault secret {VAULT_MOUNT}/{VAULT_PATH}"
    elif backend == "env":
        data = _from_env(env)
        source = "AZURE_OPENAI_ENDPOINT / AZURE_OPENAI_API_KEY / AZURE_OPENAI_DEPLOYMENT"
    else:
        raise CredentialsError(f"Unknown PIPELINEIQ_SECRETS_BACKEND={backend!r}; use 'vault' or 'env'.")

    missing = [key for key in REQUIRED_KEYS if not str(data.get(key) or "").strip()]
    if missing:
        raise CredentialsError(f"Missing LLM credential key(s) {missing} in {source}.")
    return LLMCredentials(
        endpoint=str(data["endpoint"]).strip(),
        api_key=str(data["api_key"]).strip(),
        model=str(data["model"]).strip(),
    )
