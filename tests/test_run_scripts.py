import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from pipelineiq.runs import latest_landed_run

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts" / "pipeline"))
import run_planner  # noqa: E402
import run_through_plan  # noqa: E402
import show_spec  # noqa: E402


def landed(settings, *run_ids: str) -> None:
    for run_id in run_ids:
        (settings.storage_root / "landing" / f"run_id={run_id}").mkdir(parents=True)


def test_latest_landed_run_is_the_newest_directory(telecom_settings) -> None:
    assert latest_landed_run(telecom_settings) is None
    landed(telecom_settings, "run_20261210T100000Z", "run_20261211T090000Z", "run_20261209T080000Z")
    assert latest_landed_run(telecom_settings) == "run_20261211T090000Z"


def test_run_planner_never_falls_back_to_an_older_run(telecom_settings, monkeypatch, capsys) -> None:
    landed(telecom_settings, "run_20261210T000000Z", "run_20261211T000000Z")
    old = telecom_settings.storage_root / "findings" / "run_id=run_20261210T000000Z"
    old.mkdir(parents=True)
    (old / "findings.json").write_text("{}")  # an older run has findings, the newest does not
    monkeypatch.setattr(run_planner, "load_settings", lambda: telecom_settings)
    assert run_planner.main(["run_planner.py"]) == 1
    out = capsys.readouterr().out
    assert "run run_20261211T000000Z has no findings.json; run scripts/pipeline/run_profiler_agent.py first" in out
    assert "run_20261210T000000Z" not in out


def test_run_planner_without_any_landed_run_says_so(telecom_settings, monkeypatch, capsys) -> None:
    monkeypatch.setattr(run_planner, "load_settings", lambda: telecom_settings)
    assert run_planner.main(["run_planner.py"]) == 1
    assert "run_landing_and_profile.py first" in capsys.readouterr().out


def test_show_spec_prints_the_run_it_shows_and_defaults_to_the_latest_landed(telecom_settings, monkeypatch, capsys) -> None:
    landed(telecom_settings, "run_20261210T000000Z", "run_20261211T000000Z")
    for run_id in ("run_20261210T000000Z",):  # only the older run has a spec
        folder = telecom_settings.storage_root / "spec" / f"run_id={run_id}"
        folder.mkdir(parents=True)
        (folder / "pipeline_spec.json").write_text(json.dumps({}))
    monkeypatch.setattr(show_spec, "load_settings", lambda: telecom_settings)
    assert show_spec.main(["show_spec.py"]) == 1
    assert "run run_20261211T000000Z has no draft spec" in capsys.readouterr().out

    doc = {"run_id": "run_20261211T000000Z", "rule_pack": "p", "targets": [], "sources": [], "rule_bindings": [], "decisions": []}
    folder = telecom_settings.storage_root / "spec" / "run_id=run_20261211T000000Z"
    folder.mkdir(parents=True)
    (folder / "pipeline_spec.json").write_text(json.dumps(doc))
    assert show_spec.main(["show_spec.py"]) == 0
    out = capsys.readouterr().out
    assert "showing run run_20261211T000000Z (latest landed run)" in out and "run run_20261211T000000Z  pack p" in out
    doc["run_id"] = "run_20261210T000000Z"
    (telecom_settings.storage_root / "spec" / "run_id=run_20261210T000000Z" / "pipeline_spec.json").write_text(json.dumps(doc))
    assert show_spec.main(["show_spec.py", "run_20261210T000000Z"]) == 0  # an explicit run id is honoured
    assert "showing run run_20261210T000000Z:" in capsys.readouterr().out


def fake_stages(monkeypatch, fail_at: str | None = None) -> list[str]:
    calls: list[str] = []

    def land_run(dataset, settings, pack):
        calls.append("landing")
        return SimpleNamespace(run_id="run_x", files=[1, 2], checksums_ok=True)

    def profile_run(landing, settings):
        return SimpleNamespace(profile_path="p.json")

    def agent(name, tokens, **extra):
        def run(llm, settings, run_id, on_step=None):
            calls.append(name)
            if fail_at == name:
                raise RuntimeError(f"{name} exploded")
            return SimpleNamespace(tokens=tokens, steps=2, **extra)
        return run

    monkeypatch.setattr(run_through_plan, "land_run", land_run)
    monkeypatch.setattr(run_through_plan, "profile_run", profile_run)
    monkeypatch.setattr(run_through_plan, "landed_files", lambda s, r: {})
    monkeypatch.setattr(run_through_plan.MaskingGate, "from_rule_pack", classmethod(lambda cls, *a: None))
    monkeypatch.setattr(run_through_plan, "GuardedLLM", lambda *a: None)
    monkeypatch.setattr(run_through_plan, "LLMClient", lambda: None)
    monkeypatch.setattr(run_through_plan, "run_profiler_agent",
                        agent("profiler", 1200, output=SimpleNamespace(column_roles=[1] * 5, findings=[1])))
    monkeypatch.setattr(run_through_plan, "run_planner_agent", agent(
        "planner", 3400, spec=SimpleNamespace(decisions=[1, 2, 3]), approval_ids={"D02": 1}, spec_path="spec.json"))
    return calls


def test_run_through_plan_prints_tokens_per_stage(telecom_settings, monkeypatch, capsys) -> None:
    calls = fake_stages(monkeypatch)
    assert run_through_plan.run_through_plan(telecom_settings, Path("ds")) == 0
    out = capsys.readouterr().out
    assert calls == ["landing", "profiler", "planner"]
    assert "LLM tokens 0" in out and "LLM tokens 1200" in out and "LLM tokens 3400" in out
    assert "approvals needed: D02" in out and "show_spec.py run_x" in out


@pytest.mark.parametrize("fail_at,ran", [("profiler", ["landing", "profiler"]), ("planner", ["landing", "profiler", "planner"])])
def test_run_through_plan_stops_at_the_first_failure(telecom_settings, monkeypatch, capsys, fail_at, ran) -> None:
    calls = fake_stages(monkeypatch, fail_at)
    assert run_through_plan.run_through_plan(telecom_settings, Path("ds")) == 1
    out = capsys.readouterr().out
    assert calls == ran and f"FAIL (RuntimeError): {fail_at} exploded" in out and "Next:" not in out
