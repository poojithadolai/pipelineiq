from types import SimpleNamespace
from typing import Any

import pytest

from pipelineiq.credentials import CredentialsError, load_llm_credentials

VAULT_ENV = {"VAULT_ADDR": "http://127.0.0.1:8200", "VAULT_TOKEN": "tok"}
SECRET = {"endpoint": "https://foundry.example.com/", "api_key": "sk-secret", "model": "gpt-6-luna"}


class FakeKV:
    def __init__(self, data: dict[str, Any] | None, error: Exception | None = None) -> None:
        self.data, self.error, self.calls = data, error, []

    def read_secret_version(self, **kwargs: Any) -> dict[str, Any]:
        self.calls.append(kwargs)
        if self.error:
            raise self.error
        return {"data": {"data": self.data}}


def fake_factory(data=SECRET, authenticated=True, error=None):
    kv = FakeKV(data, error)
    client = SimpleNamespace(
        is_authenticated=lambda: authenticated,
        secrets=SimpleNamespace(kv=SimpleNamespace(v2=kv)),
    )
    return kv, (lambda url, token: client)


def test_vault_success_and_hidden_key() -> None:
    kv, factory = fake_factory()
    creds = load_llm_credentials(VAULT_ENV, factory)
    assert kv.calls[0]["path"] == "llm" and kv.calls[0]["mount_point"] == "secret"
    assert creds.model == "gpt-6-luna"
    assert creds.base_url == "https://foundry.example.com/openai/v1/"
    assert "sk-secret" not in repr(creds)


def test_vault_missing_env() -> None:
    with pytest.raises(CredentialsError, match="VAULT_TOKEN"):
        load_llm_credentials({"VAULT_ADDR": "http://x"}, fake_factory()[1])


def test_vault_not_authenticated() -> None:
    with pytest.raises(CredentialsError, match="not authenticated"):
        load_llm_credentials(VAULT_ENV, fake_factory(authenticated=False)[1])


def test_vault_read_error_does_not_leak_token() -> None:
    with pytest.raises(CredentialsError) as err:
        load_llm_credentials(VAULT_ENV, fake_factory(error=ConnectionError("refused"))[1])
    assert "secret/llm" in str(err.value) and "tok" not in str(err.value)


def test_vault_missing_key() -> None:
    with pytest.raises(CredentialsError, match="api_key"):
        load_llm_credentials(VAULT_ENV, fake_factory(data={"endpoint": "e", "model": "m"})[1])


def test_env_fallback_only_when_selected() -> None:
    env = {
        "AZURE_OPENAI_ENDPOINT": "https://e",
        "AZURE_OPENAI_API_KEY": "k",
        "AZURE_OPENAI_DEPLOYMENT": "gpt-6-luna",
    }
    with pytest.raises(CredentialsError, match="Vault"):
        load_llm_credentials(env)
    creds = load_llm_credentials({**env, "PIPELINEIQ_SECRETS_BACKEND": "env"})
    assert creds.base_url == "https://e/openai/v1/"


def test_unknown_backend() -> None:
    with pytest.raises(CredentialsError, match="Unknown"):
        load_llm_credentials({"PIPELINEIQ_SECRETS_BACKEND": "aws"})
