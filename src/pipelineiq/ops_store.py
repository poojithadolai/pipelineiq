"""Ops store (PostgreSQL ``pipelineiq_ops``): runs, file registry, prompt audit, agent actions.

Every function takes the DSN (``settings.ops_db_dsn``) and uses a short-lived connection
that commits on success and rolls back on error.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import psycopg2
from psycopg2.extras import Json

SCHEMA_PATH = Path(__file__).resolve().parents[2] / "sql" / "ops_schema.sql"


@contextmanager
def connect(dsn: str) -> Iterator[Any]:
    """Yield a psycopg2 connection; commit on success, roll back on error, always close."""
    conn = psycopg2.connect(dsn)
    try:
        with conn:
            yield conn
    finally:
        conn.close()


def apply_schema(dsn: str, schema_path: Path = SCHEMA_PATH) -> None:
    """Apply the idempotent ops schema."""
    with connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(schema_path.read_text(encoding="utf-8"))


def create_run(dsn: str, run_id: str, rule_pack: str, status: str = "running") -> None:
    """Insert a new pipeline run; a duplicate run_id raises ``psycopg2.IntegrityError``."""
    with connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(
            "INSERT INTO pipeline_run (run_id, status, rule_pack) VALUES (%s, %s, %s)",
            (run_id, status, rule_pack),
        )


def set_run_status(dsn: str, run_id: str, status: str) -> None:
    """Update the status of an unfinished run."""
    with connect(dsn) as conn, conn.cursor() as cur:
        cur.execute("UPDATE pipeline_run SET status = %s WHERE run_id = %s", (status, run_id))


def finish_run(dsn: str, run_id: str, status: str) -> None:
    """Set the final status and finished_at timestamp."""
    with connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(
            "UPDATE pipeline_run SET status = %s, finished_at = now() WHERE run_id = %s",
            (status, run_id),
        )


def register_file(
    dsn: str,
    run_id: str,
    file_name: str,
    role: str,
    landed_path: str,
    sha256: str,
    size_bytes: int,
    manifest_sha256: str | None,
    checksum_ok: bool,
) -> None:
    """Record a landed file (upsert on run_id + file_name)."""
    with connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO source_file_registry
                (run_id, file_name, role, landed_path, sha256, size_bytes, manifest_sha256, checksum_ok)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (run_id, file_name) DO UPDATE SET
                role = EXCLUDED.role, landed_path = EXCLUDED.landed_path, sha256 = EXCLUDED.sha256,
                size_bytes = EXCLUDED.size_bytes, manifest_sha256 = EXCLUDED.manifest_sha256,
                checksum_ok = EXCLUDED.checksum_ok
            """,
            (run_id, file_name, role, landed_path, sha256, size_bytes, manifest_sha256, checksum_ok),
        )


def log_prompt(
    dsn: str, run_id: str, agent: str, prompt_masked: str, masked_entity_counts: Mapping[str, int],
    trusted_static: bool = False,
) -> int:
    """Audit a masked prompt; returns the log id. ``trusted_static`` flags prompts with unmasked pack text."""
    with connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO prompt_audit_log (run_id, agent, prompt_masked, masked_entity_counts, trusted_static)
            VALUES (%s, %s, %s, %s, %s) RETURNING id
            """,
            (run_id, agent, prompt_masked, Json(dict(masked_entity_counts)), trusted_static),
        )
        return int(cur.fetchone()[0])


def log_agent_action(
    dsn: str, run_id: str, agent: str, action: str, detail: Mapping[str, Any], outcome: str
) -> int:
    """Record an agent action; returns the log id."""
    with connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO agent_action_log (run_id, agent, action, detail, outcome)
            VALUES (%s, %s, %s, %s, %s) RETURNING id
            """,
            (run_id, agent, action, Json(dict(detail)), outcome),
        )
        return int(cur.fetchone()[0])


_APPROVAL_COLUMNS = (
    "id, run_id, decision_id, summary, evidence, proposed, alternatives, status, decided_by, decided_at, "
    "comment, final_choice"
)


def _approval_rows(cur: Any) -> list[dict[str, Any]]:
    names = [c[0] for c in cur.description]
    return [dict(zip(names, row, strict=True)) for row in cur.fetchall()]


def create_approval_request(
    dsn: str, run_id: str, decision_id: str, summary: str, evidence: list[Any], proposed: Mapping[str, Any],
    alternatives: list[Any],
) -> int:
    """Open an approval request; re-planning refreshes a still-pending one and never touches a decided one."""
    with connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO approval_request (run_id, decision_id, summary, evidence, proposed, alternatives)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (run_id, decision_id) DO UPDATE SET
                summary = EXCLUDED.summary, evidence = EXCLUDED.evidence,
                proposed = EXCLUDED.proposed, alternatives = EXCLUDED.alternatives
            WHERE approval_request.status = 'pending'
            RETURNING id
            """,
            (run_id, decision_id, summary, Json(evidence), Json(dict(proposed)), Json(alternatives)),
        )
        row = cur.fetchone()
        if row is None:  # already decided: keep the decision
            cur.execute("SELECT id FROM approval_request WHERE run_id = %s AND decision_id = %s", (run_id, decision_id))
            row = cur.fetchone()
        return int(row[0])


def list_approval_requests(dsn: str, run_id: str | None = None, status: str | None = None) -> list[dict[str, Any]]:
    with connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(
            f"SELECT {_APPROVAL_COLUMNS} FROM approval_request "
            "WHERE (%s::text IS NULL OR run_id = %s) AND (%s::text IS NULL OR status = %s) ORDER BY id",
            (run_id, run_id, status, status),
        )
        return _approval_rows(cur)


def get_approval_request(dsn: str, approval_id: int) -> dict[str, Any] | None:
    with connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(f"SELECT {_APPROVAL_COLUMNS} FROM approval_request WHERE id = %s", (approval_id,))
        rows = _approval_rows(cur)
        return rows[0] if rows else None


def decide_approval(
    dsn: str, approval_id: int, status: str, decided_by: str, comment: str | None, final_choice: str | None = None
) -> dict[str, Any]:
    """Record a human decision on a pending request; a request is decided once."""
    with connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(
            f"""
            UPDATE approval_request SET status = %s, decided_by = %s, decided_at = now(), comment = %s,
                final_choice = %s
            WHERE id = %s AND status = 'pending' RETURNING {_APPROVAL_COLUMNS}
            """,
            (status, decided_by, comment, final_choice, approval_id),
        )
        rows = _approval_rows(cur)
    if not rows:
        raise ValueError(f"approval request {approval_id} does not exist or is already decided")
    return rows[0]


def withdraw_pending_approval(dsn: str, run_id: str, decision_id: str) -> bool:
    """Delete a still-pending request (its decision no longer needs a human); decided requests are history."""
    with connect(dsn) as conn, conn.cursor() as cur:
        cur.execute("DELETE FROM approval_request WHERE run_id = %s AND decision_id = %s AND status = 'pending'",
                    (run_id, decision_id))
        return cur.rowcount > 0


def list_agent_actions(dsn: str, run_id: str) -> list[dict[str, Any]]:
    """Every logged agent action of a run, oldest first (read by the run report)."""
    with connect(dsn) as conn, conn.cursor() as cur:
        cur.execute("SELECT id, agent, action, detail, outcome, created_at FROM agent_action_log "
                    "WHERE run_id = %s ORDER BY id", (run_id,))
        return _approval_rows(cur)


def list_source_files(dsn: str, run_id: str) -> list[dict[str, Any]]:
    """The landed files of a run with checksum status."""
    with connect(dsn) as conn, conn.cursor() as cur:
        cur.execute("SELECT file_name, role, sha256, size_bytes, checksum_ok FROM source_file_registry "
                    "WHERE run_id = %s ORDER BY role DESC, file_name", (run_id,))
        return _approval_rows(cur)
