import socket
import uuid

import pytest

from pipelineiq import ops_store
from pipelineiq.settings import load_settings

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def dsn() -> str:
    settings = load_settings()
    try:
        socket.create_connection((settings.ops_db_host, settings.ops_db_port), timeout=1).close()
        ops_store.apply_schema(settings.ops_db_dsn)
    except Exception as exc:  # unreachable DB or missing role/schema rights
        pytest.skip(f"ops database not available: {exc}")
    return settings.ops_db_dsn


def test_run_file_prompt_and_action_roundtrip(dsn: str) -> None:
    run_id = f"test_{uuid.uuid4().hex[:12]}"
    ops_store.create_run(dsn, run_id, "utilities_smart_meter", "landing")
    try:
        ops_store.register_file(dsn, run_id, "a.csv", "source", "/x/a.csv", "ab" * 32, 10, "ab" * 32, True)
        ops_store.register_file(dsn, run_id, "a.csv", "source", "/x/a.csv", "ab" * 32, 10, None, False)
        ops_store.log_prompt(dsn, run_id, "profiler", "hello <PERSON>", {"PERSON": 1})
        ops_store.log_prompt(dsn, run_id, "planner", "brief", {}, trusted_static=True)
        ops_store.log_agent_action(dsn, run_id, "profiler", "profile", {"tables": 3}, "ok")
        ops_store.finish_run(dsn, run_id, "done")
        with ops_store.connect(dsn) as conn, conn.cursor() as cur:
            cur.execute("SELECT status, finished_at IS NOT NULL FROM pipeline_run WHERE run_id=%s", (run_id,))
            assert cur.fetchone() == ("done", True)
            cur.execute("SELECT count(*), bool_and(checksum_ok) FROM source_file_registry WHERE run_id=%s", (run_id,))
            assert cur.fetchone() == (1, False)
            cur.execute("SELECT masked_entity_counts, trusted_static FROM prompt_audit_log WHERE run_id=%s ORDER BY id",
                        (run_id,))
            assert cur.fetchall() == [({"PERSON": 1}, False), ({}, True)]
            cur.execute("SELECT detail->>'tables' FROM agent_action_log WHERE run_id=%s", (run_id,))
            assert cur.fetchone()[0] == "3"
    finally:
        with ops_store.connect(dsn) as conn, conn.cursor() as cur:
            for table in ("agent_action_log", "prompt_audit_log", "source_file_registry", "pipeline_run"):
                cur.execute(f"DELETE FROM {table} WHERE run_id=%s", (run_id,))
