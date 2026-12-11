import json
from pathlib import Path

import pytest

from pipelineiq import landing
from pipelineiq.landing import file_sha256, land_run, new_run_id
from pipelineiq.settings import Settings


class FakeOps:
    def __init__(self) -> None:
        self.runs: dict[str, str] = {}
        self.files: list[tuple] = []

    def create_run(self, dsn, run_id, rule_pack, status="running"):
        self.runs[run_id] = status

    def register_file(self, dsn, run_id, *args):
        self.files.append((run_id, *args))

    def set_run_status(self, dsn, run_id, status):
        self.runs[run_id] = status

    def finish_run(self, dsn, run_id, status):
        self.runs[run_id] = status


def make_dataset(root: Path, corrupt_manifest: bool = False) -> Path:
    (root / "source_extracts").mkdir(parents=True)
    (root / "reference_data").mkdir()
    manifest: dict[str, dict] = {}
    for rel, content in {
        "source_extracts/a.csv": b"MeterID,KWH\nM1, 0.5 \n",
        "source_extracts/b.json": b'{"batches": []}',
        "reference_data/customer_master.csv": b"customer_id\nC1\n\xff\xfe",
    }.items():
        path = root / rel
        path.write_bytes(content)
        manifest[rel] = {"sha256": file_sha256(path), "bytes": len(content)}
    if corrupt_manifest:
        manifest["source_extracts/a.csv"]["sha256"] = "0" * 64
    (root / "dataset_manifest.json").write_text(json.dumps({"files": manifest}), encoding="utf-8")
    return root


@pytest.fixture
def settings(tmp_path: Path) -> Settings:
    return Settings(project_root=tmp_path, storage_root=tmp_path / "lake")


def test_run_id_format() -> None:
    assert new_run_id().startswith("run_") and new_run_id().endswith("Z") and len(new_run_id()) == 20


def test_copy_is_byte_identical_and_registered(tmp_path: Path, settings: Settings) -> None:
    ops = FakeOps()
    result = land_run(make_dataset(tmp_path / "ds"), settings, "any_pack", ops=ops)
    assert result.checksums_ok and len(result.files) == 3
    assert result.run_dir == settings.storage_root / "landing" / f"run_id={result.run_id}"
    for f in result.files:
        assert f.landed_path.read_bytes() == f.source_path.read_bytes()
        assert f.sha256 == f.manifest_sha256 and f.size_bytes == f.landed_path.stat().st_size
    assert {f.role for f in result.files} == {"source", "reference"}
    assert len(ops.files) == 3 and ops.runs[result.run_id] == "landed"


def test_checksum_mismatch_is_detected(tmp_path: Path, settings: Settings) -> None:
    ops = FakeOps()
    result = land_run(make_dataset(tmp_path / "ds", corrupt_manifest=True), settings, "any_pack", ops=ops)
    bad = [f for f in result.files if not f.checksum_ok]
    assert [f.file_name for f in bad] == ["a.csv"]
    assert not result.checksums_ok and ops.runs[result.run_id] == "failed_checksum"
    assert [row[-1] for row in ops.files].count(False) == 1


def test_existing_run_is_not_overwritten(tmp_path: Path, settings: Settings) -> None:
    dataset = make_dataset(tmp_path / "ds")
    first = land_run(dataset, settings, "any_pack", run_id="run_20130101T000000Z", ops=FakeOps())
    marker = first.run_dir / "a.csv"
    marker.write_bytes(b"tampered")
    ops = FakeOps()
    with pytest.raises(FileExistsError):
        land_run(dataset, settings, "any_pack", run_id="run_20130101T000000Z", ops=ops)
    assert marker.read_bytes() == b"tampered" and not ops.runs


def test_missing_manifest_fails_before_landing(tmp_path: Path, settings: Settings) -> None:
    dataset = make_dataset(tmp_path / "ds")
    (dataset / landing.MANIFEST_NAME).unlink()
    with pytest.raises(FileNotFoundError):
        land_run(dataset, settings, "any_pack", ops=FakeOps())
    assert not (settings.storage_root / "landing").exists()
