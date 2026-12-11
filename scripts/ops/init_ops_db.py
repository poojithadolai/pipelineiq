"""Apply the ops schema (sql/ops_schema.sql) to the pipelineiq_ops database.

Usage: source scripts/env.sh && python scripts/ops/init_ops_db.py
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from pipelineiq import ops_store  # noqa: E402
from pipelineiq.settings import load_settings  # noqa: E402


def main() -> int:
    settings = load_settings()
    ops_store.apply_schema(settings.ops_db_dsn)
    print(f"ops schema applied to {settings.ops_db_name} on {settings.ops_db_host}:{settings.ops_db_port}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
