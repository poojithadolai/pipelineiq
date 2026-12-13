"""DEV-ONLY, off by default: score a finished run against the dataset's answer key.

The answer key is a development tool, never a production input, so this DAG is separate from `pipelineiq`, is created
paused, and is never triggered by it. Unpause it only in a development environment, then trigger it with the run id.
It runs scripts/pipeline/run_evaluation.py (no LLM) and writes data/lake/eval/run_id=<id>/evaluation.{json,md}.
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))  # the package is not pip-installed

from airflow.sdk.exceptions import AirflowFailException
from airflow.sdk import DAG, Param, get_current_context, task

from pipelineiq.orchestration import StageFailed, run_script
from pipelineiq.settings import load_settings

with DAG(
    dag_id="pipelineiq_dev_evaluation",
    description="DEV ONLY: evaluate a run against the answer key (paused by default; not part of production)",
    schedule=None,
    start_date=None,
    catchup=False,
    is_paused_upon_creation=True,
    params={"run_id": Param("", type="string", description="Run to evaluate (required)")},
    tags=["pipelineiq", "dev-only"],
) as dag:

    @task
    def evaluate_run() -> str:
        pipelineiq_run_id = (get_current_context()["params"].get("run_id") or "").strip()
        if not pipelineiq_run_id:
            raise AirflowFailException("trigger with the parameter run_id")
        try:
            run_script(load_settings(), "run_evaluation.py", pipelineiq_run_id)
        except StageFailed as exc:
            raise AirflowFailException(str(exc)) from exc
        return pipelineiq_run_id

    evaluate_run()
