"""PipelineIQ production DAG: landing_and_profile -> drift_check -> profiler_agent -> planner -> approval_gate -> bronze -> silver ->
gold -> run_report.

Every task runs the existing stage script with the run id (no pipeline logic here). The run id is created by
landing_and_profile and passed on through XCom, so one DAG run is self-contained. To resume an existing run (for
example after the human approved), trigger with the parameter ``run_id``: landing is skipped, and when that run already
has an approved spec the profiler agent and planner do nothing at all (no LLM call, no file touched); without an approved
spec they run normally, except that a spec planned by the drift stage (inherited from the previous approved run) also
skips them. drift_check compares a new delivery with the previous approved run (no LLM). The ``dataset`` parameter is optional and only used to land a new run. Task functions never name
a parameter after an Airflow context key (run_id, params, ti, ...): their run id parameter is ``pipelineiq_run_id``. A stage that fails (non-zero exit, red reconciliation) fails its task and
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
from airflow.sdk import DAG, Param, get_current_context, task
from airflow.sdk.bases.sensor import BaseSensorOperator

from pipelineiq import ops_store
from pipelineiq.orchestration import (
    StageFailed,
    approval_gate_status,
    gate_instructions,
    is_landed,
    parse_run_id,
    run_drift_unless_approved,
    run_script,
    run_stage_unless_approved,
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


def _stage_unless_approved(script: str, pipelineiq_run_id: str) -> str:
    """Profiler agent and planner: free and safe when the run already has an approved spec."""
    try:
        return run_stage_unless_approved(load_settings(), script, pipelineiq_run_id)
    except StageFailed as exc:
        raise AirflowFailException(str(exc)) from exc


class ApprovalGateSensor(BaseSensorOperator):
    """Succeeds only when the run's approved spec exists AND no approval request is pending; otherwise tells the
    human which commands to run. A timeout fails the task with a clear message."""

    template_fields = ("pipelineiq_run_id",)

    def __init__(self, *, pipelineiq_run_id: str, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.pipelineiq_run_id = pipelineiq_run_id

    def poke(self, context: Any) -> bool:
        settings = load_settings()
        status = approval_gate_status(ops_store, settings.ops_db_dsn, settings, self.pipelineiq_run_id)
        print(gate_instructions(status), flush=True)
        return status.ready

    def execute(self, context: Any) -> Any:
        try:
            return super().execute(context)
        except AirflowSensorTimeout as exc:
            raise AirflowFailException(
                f"approval gate for {self.pipelineiq_run_id} not open after {self.timeout}s: approve the pending requests and "
                f"run approvals.py finalize {self.pipelineiq_run_id}, then re-trigger this DAG with run_id={self.pipelineiq_run_id}") from exc


with DAG(
    dag_id="pipelineiq",
    description="Landing -> Bronze -> Silver -> Gold with a human approval gate and a run report",
    schedule=None,
    start_date=None,
    catchup=False,
    max_active_runs=1,
    params={"run_id": Param("", type="string", description="Resume this run instead of landing a new one"),
            "dataset": Param("", type="string", description=f"Optional; dataset folder to land a NEW run (default {DEFAULT_DATASET}); ignored when run_id is given")},
    tags=["pipelineiq", "production"],
) as dag:

    @task
    def landing_and_profile() -> str:
        # DAG parameters are read from the context here: a task function must not name a parameter after an Airflow
        # context key (run_id, params, ti, ...).
        params = get_current_context()["params"]
        settings = load_settings()
        resume = (params.get("run_id") or "").strip()
        if resume:
            if not is_landed(settings, resume):
                raise AirflowFailException(f"run {resume} is not landed; clear the run_id parameter to land a new run")
            print(f"resuming run {resume}")
            return resume
        try:
            out = run_script(settings, "run_landing_and_profile.py", (params.get("dataset") or "").strip() or DEFAULT_DATASET)
            return parse_run_id(out)
        except StageFailed as exc:
            raise AirflowFailException(str(exc)) from exc

    @task
    def drift_check(pipelineiq_run_id: str) -> str:
        """Deterministic schema-drift check against the previous approved run (no LLM). With an earlier approved run and
        matching sources it plans the spec by inheritance (one approval per changed table, none when nothing changed);
        otherwise the profiler agent and planner below do the full planning."""
        try:
            return run_drift_unless_approved(load_settings(), pipelineiq_run_id)
        except StageFailed as exc:
            raise AirflowFailException(str(exc)) from exc

    @task
    def profiler_agent(pipelineiq_run_id: str) -> str:
        return _stage_unless_approved("run_profiler_agent.py", pipelineiq_run_id)

    @task
    def planner(pipelineiq_run_id: str) -> str:
        return _stage_unless_approved("run_planner.py", pipelineiq_run_id)

    @task
    def bronze(pipelineiq_run_id: str) -> str:
        _stage("run_bronze.py", pipelineiq_run_id)
        return pipelineiq_run_id

    @task
    def silver(pipelineiq_run_id: str) -> str:
        _stage("run_silver.py", pipelineiq_run_id)
        return pipelineiq_run_id

    @task
    def gold(pipelineiq_run_id: str) -> str:
        _stage("run_gold.py", pipelineiq_run_id)
        return pipelineiq_run_id

    @task
    def run_report(pipelineiq_run_id: str) -> str:
        _stage("build_run_report.py", pipelineiq_run_id)
        return pipelineiq_run_id

    landed = landing_and_profile()
    drift_checked = drift_check(landed)
    profiled = profiler_agent(drift_checked)
    planned = planner(profiled)
    approval_gate = ApprovalGateSensor(task_id="approval_gate", pipelineiq_run_id=planned, poke_interval=GATE_POKE_SECONDS,
                                       timeout=GATE_TIMEOUT_SECONDS, mode="reschedule")
    built_bronze = bronze(landed)
    approval_gate >> built_bronze
    built_silver = silver(built_bronze)
    built_gold = gold(built_silver)
    run_report(built_gold)
