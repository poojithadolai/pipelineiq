"""PipelineIQ production DAG: landing_and_profile -> profiler_agent -> planner -> approval_gate -> bronze -> silver ->
gold -> run_report.

Every task runs the existing stage script with the run id (no pipeline logic here). The run id is created by
landing_and_profile and passed on through XCom, so one DAG run is self-contained. To resume an existing run (for
example after the human approved), trigger with the parameter ``run_id``: landing is skipped, and the profiler and
planner are skipped when their outputs exist. A stage that fails (non-zero exit, red reconciliation) fails its task and
every downstream task is skipped (upstream_failed). Generated code is reused from the registry, so a re-trigger makes
zero LLM calls. The answer-key evaluation is NOT part of this DAG (see pipelineiq_dev_evaluation_dag.py).

Airflow process environment (set by `source scripts/env.sh` before starting Airflow): VAULT_ADDR and VAULT_TOKEN (the
LLM secret is read from Vault by the existing loader), PIPELINEIQ_DB_PASSWORD (ops database), STORAGE_ROOT.
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))  # the package is not pip-installed

from typing import Any

from airflow.sdk.exceptions import AirflowFailException, AirflowSensorTimeout
from airflow.sdk import DAG, Param, task
from airflow.sdk.bases.sensor import BaseSensorOperator

from pipelineiq import ops_store
from pipelineiq.orchestration import (
    StageFailed,
    approval_gate_status,
    gate_instructions,
    has_approved_spec,
    has_draft_spec,
    has_findings,
    is_landed,
    parse_run_id,
    run_script,
)
from pipelineiq.settings import load_settings

DEFAULT_DATASET = "data/synthetic/utilities_smart_meter_v1"
GATE_POKE_SECONDS = 60
GATE_TIMEOUT_SECONDS = 24 * 3600


def _stage(script: str, *args: str) -> None:
    try:
        run_script(load_settings(), script, *args)
    except StageFailed as exc:
        raise AirflowFailException(str(exc)) from exc


class ApprovalGateSensor(BaseSensorOperator):
    """Succeeds only when the run's approved spec exists AND no approval request is pending; otherwise tells the
    human which commands to run. A timeout fails the task with a clear message."""

    template_fields = ("run_id",)

    def __init__(self, *, run_id: str, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.run_id = run_id

    def poke(self, context: Any) -> bool:
        settings = load_settings()
        status = approval_gate_status(ops_store, settings.ops_db_dsn, settings, self.run_id)
        print(gate_instructions(status), flush=True)
        return status.ready

    def execute(self, context: Any) -> Any:
        try:
            return super().execute(context)
        except AirflowSensorTimeout as exc:
            raise AirflowFailException(
                f"approval gate for {self.run_id} not open after {self.timeout}s: approve the pending requests and "
                f"run approvals.py finalize {self.run_id}, then re-trigger this DAG with run_id={self.run_id}") from exc


with DAG(
    dag_id="pipelineiq",
    description="Landing -> Bronze -> Silver -> Gold with a human approval gate and a run report",
    schedule=None,
    start_date=None,
    catchup=False,
    max_active_runs=1,
    params={"run_id": Param("", type="string", description="Resume this run instead of landing a new one"),
            "dataset": Param(DEFAULT_DATASET, type="string", description="Dataset folder to land")},
    tags=["pipelineiq", "production"],
) as dag:

    @task
    def landing_and_profile(params: dict[str, Any] | None = None) -> str:
        settings = load_settings()
        resume = ((params or {}).get("run_id") or "").strip()
        if resume:
            if not is_landed(settings, resume):
                raise AirflowFailException(f"run {resume} is not landed; clear the run_id parameter to land a new run")
            print(f"resuming run {resume}")
            return resume
        try:
            out = run_script(settings, "run_landing_and_profile.py", (params or {}).get("dataset") or DEFAULT_DATASET)
            return parse_run_id(out)
        except StageFailed as exc:
            raise AirflowFailException(str(exc)) from exc

    @task
    def profiler_agent(run_id: str) -> str:
        if has_findings(load_settings(), run_id):
            print(f"findings exist for {run_id}; profiler agent skipped")
        else:
            _stage("run_profiler_agent.py", run_id)
        return run_id

    @task
    def planner(run_id: str) -> str:
        settings = load_settings()
        if has_approved_spec(settings, run_id) or has_draft_spec(settings, run_id):
            print(f"a spec exists for {run_id}; planner skipped")
        else:
            _stage("run_planner.py", run_id)
        return run_id

    @task
    def bronze(run_id: str) -> str:
        _stage("run_bronze.py", run_id)
        return run_id

    @task
    def silver(run_id: str) -> str:
        _stage("run_silver.py", run_id)
        return run_id

    @task
    def gold(run_id: str) -> str:
        _stage("run_gold.py", run_id)
        return run_id

    @task
    def run_report(run_id: str) -> str:
        _stage("build_run_report.py", run_id)
        return run_id

    landed = landing_and_profile()
    profiled = profiler_agent(landed)
    planned = planner(profiled)
    approval_gate = ApprovalGateSensor(task_id="approval_gate", run_id=planned, poke_interval=GATE_POKE_SECONDS,
                                       timeout=GATE_TIMEOUT_SECONDS, mode="reschedule")
    built_bronze = bronze(landed)
    approval_gate >> built_bronze
    built_silver = silver(built_bronze)
    built_gold = gold(built_silver)
    run_report(built_gold)
