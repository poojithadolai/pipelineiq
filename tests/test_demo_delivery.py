"""The drift demo generator: deterministic, only a copy of landed files, refuses to write inside data/synthetic."""

import importlib.util
import json
from pathlib import Path

from drift_support import land_and_profile

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "demo" / "make_drift_delivery.py"


def load():
    spec = importlib.util.spec_from_file_location("make_drift_delivery", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class RolesOps:
    def list_source_files(self, dsn: str, run_id: str) -> list[dict]:
        return [{"file_name": "calls.csv", "role": "source"}, {"file_name": "subscribers.csv", "role": "reference"}]


def test_delivery_renames_adds_a_column_copies_the_rest_and_is_deterministic(telecom_settings, telecom_gate, tmp_path, monkeypatch) -> None:
    module = load()
    land_and_profile(telecom_settings, telecom_gate, "run_a")
    monkeypatch.setattr(module, "RENAMES", {"call_start": "started_at", "duration_sec": "seconds"})
    first = module.build_delivery("run_a", tmp_path / "out1", telecom_settings, RolesOps())
    module.build_delivery("run_a", tmp_path / "out2", telecom_settings, RolesOps())
    assert first["changed_file"] == "calls.csv"
    lines = (tmp_path / "out1" / "source_extracts" / "calls.csv").read_text().splitlines()
    assert lines[0] == "call_id,subscriber_id,started_at,seconds,exported_at,Quality"
    assert len(lines) == 25 and lines[1].endswith(",") and lines[24].count(",") == 5  # same rows, extra column mostly empty
    landed = telecom_settings.storage_root / "landing" / "run_id=run_a"
    original = (landed / "calls.csv").read_text().splitlines()
    assert [row.rsplit(",", 1)[0] for row in lines[1:]] == original[1:]  # values untouched
    assert (tmp_path / "out1" / "reference_data" / "subscribers.csv").read_bytes() == (landed / "subscribers.csv").read_bytes()
    manifest = json.loads((tmp_path / "out1" / "dataset_manifest.json").read_text())
    assert set(manifest["files"]) == {"source_extracts/calls.csv", "reference_data/subscribers.csv"}
    for name in ("source_extracts/calls.csv", "reference_data/subscribers.csv"):
        assert (tmp_path / "out1" / name).read_bytes() == (tmp_path / "out2" / name).read_bytes()
    assert json.loads((tmp_path / "out2" / "dataset_manifest.json").read_text())["files"] == manifest["files"]


def test_the_script_refuses_the_synthetic_folder_and_never_names_the_answer_key(capsys) -> None:
    module = load()
    assert module.main(["x", "run_a", str(ROOT / "data" / "synthetic" / "drift")]) == 1
    assert "never be written inside data/synthetic" in capsys.readouterr().out
    assert "ground_truth" not in SCRIPT.read_text()
