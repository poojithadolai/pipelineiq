"""Step 9: the Airflow DAG (structure), the approval gate logic and the stage runner."""

import importlib.util
from pathlib import Path

import pytest
from conftest import FakeOps

from pipelineiq.orchestration import (
    StageFailed,
    approval_gate_status,
    gate_instructions,
    parse_run_id,
    run_script,
)
from pipelineiq.settings import Settings

ROOT = Path(__file__).resolve().parents[1]
RUN = "run_gate"
PRODUCTION_ORDER = ["landing_and_profile", "profiler_agent", "planner", "approval_gate", "bronze", "silver", "gold",
                    "run_report"]


def load_dag(name: str):
    pytest.importorskip("airflow")
    spec = importlib.util.spec_from_file_location(name, ROOT / "dags" / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.dag


def test_production_dag_imports_with_the_stages_in_order() -> None:
    dag = load_dag("pipelineiq_dag")
    assert set(dag.task_dict) == set(PRODUCTION_ORDER)
    for earlier, later in zip(PRODUCTION_ORDER, PRODUCTION_ORDER[1:], strict=False):
        assert earlier in dag.task_dict[later].upstream_task_ids, f"{later} must follow {earlier}"
    # the chain is linear: downstream-only stages hang off exactly their predecessor (plus the XCom source, landing)
    for task_id in ("silver", "gold", "run_report", "profiler_agent", "planner"):
        assert len(dag.task_dict[task_id].upstream_task_ids) == 1
    assert dag.task_dict["approval_gate"].mode == "reschedule" and dag.task_dict["approval_gate"].timeout > 0


def test_evaluation_is_not_in_production_and_the_dev_dag_is_paused_and_separate() -> None:
    assert not any("eval" in t for t in load_dag("pipelineiq_dag").task_dict)
    dev = load_dag("pipelineiq_dev_evaluation_dag")
    assert dev.dag_id == "pipelineiq_dev_evaluation" and dev.is_paused_upon_creation is True
    assert "dev-only" in dev.tags


def test_dags_call_existing_scripts_and_never_name_the_answer_key() -> None:
    text = "".join(p.read_text() for p in (ROOT / "dags").glob("*.py"))
    for script in ("run_landing_and_profile.py", "run_profiler_agent.py", "run_planner.py", "run_bronze.py",
                   "run_silver.py", "run_gold.py", "build_run_report.py", "run_evaluation.py"):
        assert script in text and (ROOT / "scripts" / "pipeline" / script).is_file()
    assert "ground_truth" not in text


@pytest.fixture
def gate_world(tmp_path: Path) -> tuple[Settings, FakeOps]:
    settings = Settings(project_root=tmp_path, storage_root=tmp_path / "lake")
    (settings.storage_root / "spec" / f"run_id={RUN}").mkdir(parents=True)
    return settings, FakeOps()


def approve_spec(settings: Settings) -> None:
    (settings.storage_root / "spec" / f"run_id={RUN}" / "pipeline_spec.approved.json").write_text("{}")


def test_gate_is_closed_while_a_request_is_pending_even_if_the_spec_exists(gate_world) -> None:
    settings, ops = gate_world
    ops.create_approval_request("dsn", RUN, "D03", "timestamp semantics", [], {}, [])
    approve_spec(settings)
    status = approval_gate_status(ops, "dsn", settings, RUN)
    assert not status.ready and len(status.pending) == 1
    text = gate_instructions(status)
    for command in ("approvals.py list --run run_gate --status pending", "approvals.py show 1",
                    "approvals.py approve 1", "approvals.py finalize run_gate"):
        assert command in text
    assert "<" not in text.replace("# #1", "")  # exact commands, no placeholders


def test_gate_is_closed_without_the_approved_spec_and_open_with_it_and_nothing_pending(gate_world) -> None:
    settings, ops = gate_world
    assert not approval_gate_status(ops, "dsn", settings, RUN).ready  # nothing approved yet
    ops.create_approval_request("dsn", RUN, "D03", "x", [], {}, [])
    ops.decide_approval("dsn", 1, "approved", "tester", None)
    status = approval_gate_status(ops, "dsn", settings, RUN)
    assert not status.ready and "spec not finalized" in gate_instructions(status)
    approve_spec(settings)
    status = approval_gate_status(ops, "dsn", settings, RUN)
    assert status.ready and "gate open" in gate_instructions(status)
    # another run's pending request does not block this run
    ops.create_approval_request("dsn", "run_other", "D01", "y", [], {}, [])
    assert approval_gate_status(ops, "dsn", settings, RUN).ready


def test_run_script_passes_the_run_id_streams_output_and_fails_on_nonzero(tmp_path: Path) -> None:
    scripts = tmp_path / "scripts" / "pipeline"
    scripts.mkdir(parents=True)
    (scripts / "ok.py").write_text("import sys\nprint('run_id: run_x1')\nprint('args', sys.argv[1:])\n")
    (scripts / "bad.py").write_text("print('boom')\nraise SystemExit(1)\n")
    settings = Settings(project_root=tmp_path, storage_root=tmp_path / "lake")
    lines: list[str] = []
    out = run_script(settings, "ok.py", "a", "b", emit=lines.append)
    assert parse_run_id(out) == "run_x1" and "args ['a', 'b']" in lines
    with pytest.raises(StageFailed, match="bad.py exited with status 1: boom"):
        run_script(settings, "bad.py", emit=lines.append)
    with pytest.raises(StageFailed):
        parse_run_id("no id here")


def test_orchestration_module_is_importable_without_airflow() -> None:
    assert "airflow" not in Path(ROOT / "src" / "pipelineiq" / "orchestration.py").read_text()
