"""Shared builders for the Silver tests: a telecom spec document, Bronze tables, plans and masked inputs."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from conftest import TELECOM

from pipelineiq.codegen.landed import oracle_bronze
from pipelineiq.codegen.silver_plan import silver_schema
from pipelineiq.spec import content_hash

RUN_CTX = {"run_id": "run_t", "load_ts": "2026-12-11 10:00:00"}


def column(name: str, field: str, entity: str) -> dict[str, str]:
    return {"column_id": "C000", "column": name, "field": f"{entity}.{field}"}


def telecom_spec(run_id: str = "run_t", rules: tuple[str, ...] = ("duration_present", "duration_non_negative",
                                                                    "subscriber_exists")) -> dict[str, Any]:
    return {
        "run_id": run_id, "rule_pack": "telecom_min", "targets": ["call_record", "subscriber"],
        "sources": [
            {"table_id": "T01", "source_file": "calls.csv", "table": "data", "entity": "call_record",
             "mappings": [column("subscriber_id", "subscriber_id", "call_record"),
                          column("call_start", "call_start", "call_record"),
                          column("duration_sec", "duration_sec", "call_record")],
             "absent_fields": [],
             "transformations": [
                 {"op": "parse_datetime", "column_id": "C000", "column": "call_start", "format": "%Y-%m-%d %H:%M:%S"},
                 {"op": "trim", "column_id": "C000", "column": "duration_sec"},
                 {"op": "cast_number", "column_id": "C000", "column": "duration_sec"}]},
            {"table_id": "T02", "source_file": "subscribers.csv", "table": "data", "entity": "subscriber",
             "mappings": [column("subscriber_id", "subscriber_id", "subscriber"),
                          column("subscriber_name", "subscriber_name", "subscriber"),
                          column("plan", "plan", "subscriber")],
             "absent_fields": [], "transformations": []},
        ],
        "rule_bindings": [{"rule_id": r, "columns": {}, "parameters": {}} for r in rules],
        "decisions": [],
    }


def write_approved_spec(settings: Any, spec: dict[str, Any]) -> None:
    folder = settings.storage_root / "spec" / f"run_id={spec['run_id']}"
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "pipeline_spec.json").write_text(json.dumps(spec))
    doc = {**spec, "approval": {"content_hash": content_hash(spec), "approvers": [], "finalized_at": "x"}}
    (folder / "pipeline_spec.approved.json").write_text(json.dumps(doc))


def oracle_tables() -> dict[str, pa.Table]:
    """Bronze tables of the telecom fixture, built by the deterministic readers."""
    return {"T01": oracle_bronze(TELECOM / "calls.csv", "data", RUN_CTX),
            "T02": oracle_bronze(TELECOM / "subscribers.csv", "data", RUN_CTX)}


def write_green_bronze(settings: Any, run_id: str = "run_t") -> Path:
    """Write Bronze Parquet files and a green reconciliation, as run_bronze would."""
    folder = settings.storage_root / "bronze" / f"run_id={run_id}"
    folder.mkdir(parents=True, exist_ok=True)
    tables = []
    for table_id, table in oracle_tables().items():
        pq.write_table(table, folder / f"{table_id}.parquet")
        tables.append({"table_id": table_id, "bronze_rows": table.num_rows, "ok": True, "problem": ""})
    (folder / "reconciliation.json").write_text(json.dumps({"run_id": run_id, "status": "ok", "tables": tables}))
    return folder


def silver_refs(plans: dict[str, Any], entity: str, values: dict[str, list[Any]]) -> pa.Table:
    """A validated Silver table of ``entity`` built from column lists (record_ref etc. are filled in)."""
    schema = silver_schema(plans[entity])
    n = len(next(iter(values.values())))
    data = {f.name: values.get(f.name, [None] * n) for f in schema}
    data["record_ref"] = [f"ref{i}" for i in range(n)]
    data["source_table"] = ["T02"] * n
    data["flags"] = [[] for _ in range(n)]
    return pa.table(data, schema=schema)
