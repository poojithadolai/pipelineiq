"""Step 9: the Airflow DAG (structure), the approval gate logic and the stage runner."""

import ast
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
PRODUCTION_ORDER = ["landing_and_profile", "drift_check", "profiler_agent", "planner", "approval_gate", "bronze", "silver", "gold",
                    "run_report"]


def load_module(name: str):
    pytest.importorskip("airflow")
    spec = importlib.util.spec_from_file_location(name, ROOT / "dags" / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def load_dag(name: str):
    return load_module(name).dag


def test_production_dag_imports_with_the_stages_in_order() -> None:
    dag = load_dag("pipelineiq_dag")
    assert set(dag.task_dict) == set(PRODUCTION_ORDER)
    for earlier, later in zip(PRODUCTION_ORDER, PRODUCTION_ORDER[1:], strict=False):
        assert earlier in dag.task_dict[later].upstream_task_ids, f"{later} must follow {earlier}"
    # the chain is linear: downstream-only stages hang off exactly their predecessor (plus the XCom source, landing)
    for task_id in ("silver", "gold", "run_report", "drift_check", "profiler_agent", "planner"):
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


def test_no_dag_task_function_names_a_parameter_after_an_airflow_context_key() -> None:
    """Airflow raises "The key 'run_id' in args is a part of kwargs and therefore reserved" at run time."""
    pytest.importorskip("airflow")
    from airflow.sdk.bases.decorator import KeywordParameters
    from airflow.sdk.definitions.context import KNOWN_CONTEXT_KEYS

    reserved = set(KNOWN_CONTEXT_KEYS) | {"run_id", "ti", "task_instance", "dag_run", "params", "logical_date", "ds", "dag",
                                          "task", "conf", "context", "data_interval_start", "data_interval_end"}
    assert {"run_id", "ti", "params"} <= reserved
    bad = []
    for path in sorted((ROOT / "dags").glob("*.py")):
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.FunctionDef) and any(
                    (isinstance(d, ast.Name) and d.id == "task") or (isinstance(d, ast.Attribute) and "task" in ast.dump(d))
                    for d in node.decorator_list):
                bad += [f"{path.name}:{node.name}({a.arg})" for a in [*node.args.args, *node.args.kwonlyargs]
                        if a.arg in reserved]
    assert not bad, f"reserved Airflow context names used as task parameters: {bad}"
    # and Airflow's own check, applied to every real task callable with every context key supplied
    for name in ("pipelineiq_dag", "pipelineiq_dev_evaluation_dag"):
        for task_id, op in load_dag(name).task_dict.items():
            func = getattr(op, "python_callable", None)
            if func is not None:
                KeywordParameters.determine(func, ("value",), {k: None for k in KNOWN_CONTEXT_KEYS})


def test_dag_parameter_run_id_stays_and_dataset_is_optional() -> None:
    dag = load_dag("pipelineiq_dag")
    assert dag.params["run_id"] == "" and dag.params["dataset"] == ""
    assert load_dag("pipelineiq_dev_evaluation_dag").params["run_id"] == ""


def _project(tmp_path: Path, approved: bool) -> tuple[Settings, Path]:
    scripts = tmp_path / "scripts" / "pipeline"
    scripts.mkdir(parents=True)
    marker = tmp_path / "llm_was_called"
    (scripts / "agent.py").write_text(f"import sys, pathlib\npathlib.Path({str(marker)!r}).write_text(sys.argv[1])\n")
    settings = Settings(project_root=tmp_path, storage_root=tmp_path / "lake")
    for layer, name in (("profile", "profile.json"), ("findings", "findings.json"), ("spec", "pipeline_spec.json")):
        folder = settings.storage_root / layer / f"run_id={RUN}"
        folder.mkdir(parents=True)
        (folder / name).write_text("original")
    if approved:
        approve_spec(settings)
    return settings, marker


def test_resume_with_an_approved_spec_calls_nothing_and_touches_no_file(tmp_path: Path) -> None:
    from pipelineiq.orchestration import run_stage_unless_approved

    settings, marker = _project(tmp_path, approved=True)
    before = {p: (p.read_bytes(), p.stat().st_mtime_ns) for p in settings.storage_root.rglob("*") if p.is_file()}
    lines: list[str] = []
    for script in ("agent.py", "agent.py"):  # profiler agent and planner use the same entry point
        assert run_stage_unless_approved(settings, script, RUN, emit=lines.append) == RUN
    assert lines == [f"skipped: approved spec exists for {RUN}"] * 2
    assert not marker.exists()
    assert before == {p: (p.read_bytes(), p.stat().st_mtime_ns) for p in settings.storage_root.rglob("*") if p.is_file()}


def test_resume_without_an_approved_spec_runs_the_stage_normally(tmp_path: Path) -> None:
    from pipelineiq.orchestration import run_stage_unless_approved

    settings, marker = _project(tmp_path, approved=False)
    assert run_stage_unless_approved(settings, "agent.py", RUN, emit=lambda _l: None) == RUN
    assert marker.read_text() == RUN  # the script ran with the run id


def test_dag_profiler_and_planner_tasks_use_the_skip_rule_and_pass_the_run_id_through(tmp_path: Path, monkeypatch) -> None:
    module = load_module("pipelineiq_dag")
    settings, marker = _project(tmp_path, approved=True)
    monkeypatch.setattr(module, "load_settings", lambda: settings)
    for task_id in ("profiler_agent", "planner"):
        assert module.dag.task_dict[task_id].python_callable(pipelineiq_run_id=RUN) == RUN
    assert not marker.exists()


def _draft_with_parent(settings: Settings, parent: str) -> None:
    import json

    path = settings.storage_root / "spec" / f"run_id={RUN}" / "pipeline_spec.json"
    path.write_text(json.dumps({"run_id": RUN, "parent": {"run_id": parent, "version": 1, "content_hash": "x"}}))


def test_drift_stage_runs_without_a_spec_and_skips_on_resume(tmp_path: Path) -> None:
    from pipelineiq.orchestration import run_drift_unless_approved

    settings, _ = _project(tmp_path, approved=False)
    (settings.storage_root / "spec" / f"run_id={RUN}" / "pipeline_spec.json").unlink()
    (settings.project_root / "scripts" / "pipeline" / "run_drift.py").write_text(
        "import sys, pathlib\npathlib.Path(sys.argv[0]).with_name('drift_ran').write_text(sys.argv[1])\n")
    lines: list[str] = []
    assert run_drift_unless_approved(settings, RUN, emit=lines.append) == RUN
    assert (settings.project_root / "scripts" / "pipeline" / "drift_ran").read_text() == RUN
    (settings.project_root / "scripts" / "pipeline" / "drift_ran").unlink()
    _draft_with_parent(settings, "run_before")  # an inherited draft is not planned a second time
    assert run_drift_unless_approved(settings, RUN, emit=lines.append) == RUN
    assert not (settings.project_root / "scripts" / "pipeline" / "drift_ran").exists()
    assert "already planned in drift mode from run_before" in lines[-1]


def test_drift_stage_skips_when_the_spec_is_approved(tmp_path: Path) -> None:
    from pipelineiq.orchestration import run_drift_unless_approved

    settings, marker = _project(tmp_path, approved=True)
    lines: list[str] = []
    assert run_drift_unless_approved(settings, RUN, emit=lines.append) == RUN
    assert lines == [f"skipped: approved spec exists for {RUN}"] and not marker.exists()


def test_inherited_draft_skips_profiler_and_planner(tmp_path: Path) -> None:
    from pipelineiq.orchestration import run_stage_unless_approved

    settings, marker = _project(tmp_path, approved=False)
    _draft_with_parent(settings, "run_before")
    lines: list[str] = []
    assert run_stage_unless_approved(settings, "agent.py", RUN, emit=lines.append) == RUN
    assert lines == [f"skipped: spec of {RUN} was inherited from run_before in drift mode"] and not marker.exists()
