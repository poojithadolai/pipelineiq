-- Ops store schema (idempotent). Apply with: python scripts/ops/init_ops_db.py

CREATE TABLE IF NOT EXISTS pipeline_run (
    run_id      TEXT PRIMARY KEY,
    status      TEXT NOT NULL,
    started_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at TIMESTAMPTZ,
    rule_pack   TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS source_file_registry (
    run_id          TEXT NOT NULL REFERENCES pipeline_run (run_id),
    file_name       TEXT NOT NULL,
    role            TEXT NOT NULL CHECK (role IN ('source', 'reference')),
    landed_path     TEXT NOT NULL,
    sha256          TEXT NOT NULL,
    size_bytes      BIGINT NOT NULL,
    manifest_sha256 TEXT,
    checksum_ok     BOOLEAN NOT NULL,
    PRIMARY KEY (run_id, file_name)
);

CREATE TABLE IF NOT EXISTS prompt_audit_log (
    id                   BIGSERIAL PRIMARY KEY,
    run_id               TEXT NOT NULL REFERENCES pipeline_run (run_id),
    agent                TEXT NOT NULL,
    prompt_masked        TEXT NOT NULL,
    masked_entity_counts JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);

ALTER TABLE prompt_audit_log ADD COLUMN IF NOT EXISTS trusted_static BOOLEAN NOT NULL DEFAULT false;

CREATE INDEX IF NOT EXISTS prompt_audit_log_run_idx ON prompt_audit_log (run_id);

CREATE TABLE IF NOT EXISTS agent_action_log (
    id         BIGSERIAL PRIMARY KEY,
    run_id     TEXT NOT NULL REFERENCES pipeline_run (run_id),
    agent      TEXT NOT NULL,
    action     TEXT NOT NULL,
    detail     JSONB NOT NULL DEFAULT '{}'::jsonb,
    outcome    TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS agent_action_log_run_idx ON agent_action_log (run_id);

CREATE TABLE IF NOT EXISTS approval_request (
    id           BIGSERIAL PRIMARY KEY,
    run_id       TEXT NOT NULL REFERENCES pipeline_run (run_id),
    decision_id  TEXT NOT NULL,
    summary      TEXT NOT NULL,
    evidence     JSONB NOT NULL DEFAULT '[]'::jsonb,
    proposed     JSONB NOT NULL DEFAULT '{}'::jsonb,
    alternatives JSONB NOT NULL DEFAULT '[]'::jsonb,
    status       TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'approved', 'rejected', 'changed')),
    decided_by   TEXT,
    decided_at   TIMESTAMPTZ,
    comment      TEXT,
    final_choice TEXT,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (run_id, decision_id)
);
