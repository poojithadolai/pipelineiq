"""Runtime settings loaded from environment variables."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import quote

_DEFAULT_PROJECT_ROOT = Path(__file__).resolve().parents[2]


@dataclass(frozen=True)
class Settings:
    """Immutable platform settings. The DB password never appears in repr."""

    project_root: Path
    storage_root: Path
    ops_db_host: str = "localhost"
    ops_db_port: int = 5432
    ops_db_name: str = "pipelineiq_ops"
    ops_db_user: str = "svc_pipelineiq"
    ops_db_password: str = field(default="", repr=False)

    @property
    def ops_db_dsn(self) -> str:
        """libpq/psycopg connection URL for the ops database."""
        user = quote(self.ops_db_user, safe="")
        password = quote(self.ops_db_password, safe="")
        auth = f"{user}:{password}" if password else user
        return f"postgresql://{auth}@{self.ops_db_host}:{self.ops_db_port}/{self.ops_db_name}"

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Settings:
        """Build settings from ``env`` (defaults to ``os.environ``)."""
        env = os.environ if env is None else env
        project_root = Path(env.get("PROJECT_ROOT") or _DEFAULT_PROJECT_ROOT)
        storage_root = Path(env.get("STORAGE_ROOT") or project_root / "data" / "lake")
        return cls(
            project_root=project_root,
            storage_root=storage_root,
            ops_db_host=env.get("PIPELINEIQ_DB_HOST", "localhost"),
            ops_db_port=int(env.get("PIPELINEIQ_DB_PORT", "5432")),
            ops_db_name=env.get("PIPELINEIQ_DB_NAME", "pipelineiq_ops"),
            ops_db_user=env.get("PIPELINEIQ_DB_USER", "svc_pipelineiq"),
            ops_db_password=env.get("PIPELINEIQ_DB_PASSWORD", ""),
        )


def load_settings(env: Mapping[str, str] | None = None) -> Settings:
    """Convenience wrapper for :meth:`Settings.from_env`."""
    return Settings.from_env(env)
