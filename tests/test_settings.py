from pathlib import Path

from pipelineiq.settings import Settings


def test_settings_from_env_and_hidden_password() -> None:
    s = Settings.from_env(
        {"PROJECT_ROOT": "/p", "PIPELINEIQ_DB_PASSWORD": "s3cr3t@x", "PIPELINEIQ_DB_HOST": "db"}
    )
    assert s.storage_root == Path("/p/data/lake")
    assert s.ops_db_dsn == "postgresql://svc_pipelineiq:s3cr3t%40x@db:5432/pipelineiq_ops"
    assert "s3cr3t" not in repr(s)
