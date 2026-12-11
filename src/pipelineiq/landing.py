"""Landing: copy source and reference files byte-for-byte into an immutable run folder.

Layout: ``<STORAGE_ROOT>/landing/run_id=<run_id>/<file name>``. Each file gets a sha256 and size,
is registered in the ops store, and is compared with ``dataset_manifest.json`` (dataset root).
"""

from __future__ import annotations

import hashlib
import json
import shutil
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol

from pipelineiq import ops_store
from pipelineiq.settings import Settings

MANIFEST_NAME = "dataset_manifest.json"
ROLE_DIRECTORIES = (("source", "source_extracts"), ("reference", "reference_data"))
_CHUNK = 1024 * 1024


class OpsRegistry(Protocol):
    """The ops-store functions landing needs (``pipelineiq.ops_store`` or a test fake)."""

    def create_run(self, dsn: str, run_id: str, rule_pack: str, status: str = ...) -> None: ...

    def register_file(self, dsn: str, run_id: str, file_name: str, role: str, landed_path: str,
                      sha256: str, size_bytes: int, manifest_sha256: str | None,
                      checksum_ok: bool) -> None: ...

    def set_run_status(self, dsn: str, run_id: str, status: str) -> None: ...

    def finish_run(self, dsn: str, run_id: str, status: str) -> None: ...


@dataclass(frozen=True)
class LandedFile:
    """One landed file with its checksum verdict."""

    file_name: str
    role: str
    source_path: Path
    landed_path: Path
    sha256: str
    size_bytes: int
    manifest_sha256: str | None
    checksum_ok: bool


@dataclass(frozen=True)
class LandingResult:
    """Outcome of a landing run."""

    run_id: str
    rule_pack: str
    run_dir: Path
    files: tuple[LandedFile, ...]

    @property
    def checksums_ok(self) -> bool:
        return all(f.checksum_ok for f in self.files)


def landing_dir(settings: Settings, run_id: str) -> Path:
    """Folder holding the landed files of ``run_id``."""
    return settings.storage_root / "landing" / f"run_id={run_id}"


def landed_files(settings: Settings, run_id: str) -> dict[str, Path]:
    """Map file name to path for every landed file of ``run_id``."""
    return {p.name: p for p in sorted(landing_dir(settings, run_id).iterdir()) if p.is_file()}


def new_run_id(now: datetime | None = None) -> str:
    """``run_YYYYMMDDTHHMMSSZ`` in UTC."""
    return f"run_{(now or datetime.now(UTC)).strftime('%Y%m%dT%H%M%SZ')}"


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        while chunk := fh.read(_CHUNK):
            digest.update(chunk)
    return digest.hexdigest()


def _load_manifest(dataset_root: Path) -> dict[str, Any]:
    path = dataset_root / MANIFEST_NAME
    if not path.is_file():
        raise FileNotFoundError(f"{MANIFEST_NAME} not found in {dataset_root}")
    return json.loads(path.read_text(encoding="utf-8")).get("files", {})


def _discover(dataset_root: Path) -> list[tuple[str, Path]]:
    found: list[tuple[str, Path]] = []
    for role, directory in ROLE_DIRECTORIES:
        folder = dataset_root / directory
        if not folder.is_dir():
            raise FileNotFoundError(f"Missing dataset folder: {folder}")
        found.extend((role, p) for p in sorted(folder.iterdir()) if p.is_file())
    return found


def land_run(
    source_dir: str | Path,
    settings: Settings,
    rule_pack: str,
    *,
    run_id: str | None = None,
    ops: OpsRegistry = ops_store,  # type: ignore[assignment]
) -> LandingResult:
    """Land the dataset under ``source_dir`` into a new run folder and register every file.

    Raises ``FileExistsError`` if the run folder already exists (never overwritten).
    A checksum mismatch does not stop landing; it is reported per file and the run is marked failed.
    """
    dataset_root = Path(source_dir)
    manifest = _load_manifest(dataset_root)
    candidates = _discover(dataset_root)
    names = [p.name for _, p in candidates]
    if len(set(names)) != len(names):
        raise ValueError("Source and reference files must have unique names")

    run_id = run_id or new_run_id()
    run_dir = landing_dir(settings, run_id)
    run_dir.parent.mkdir(parents=True, exist_ok=True)
    run_dir.mkdir(exist_ok=False)

    dsn = settings.ops_db_dsn
    ops.create_run(dsn, run_id, rule_pack, "landing")
    landed: list[LandedFile] = []
    for role, src in candidates:
        dest = run_dir / src.name
        shutil.copyfile(src, dest)
        sha256 = file_sha256(dest)
        entry = manifest.get(f"{src.parent.name}/{src.name}", {})
        expected = entry.get("sha256")
        record = LandedFile(
            file_name=src.name,
            role=role,
            source_path=src,
            landed_path=dest,
            sha256=sha256,
            size_bytes=dest.stat().st_size,
            manifest_sha256=expected,
            checksum_ok=expected == sha256 and entry.get("bytes") in (None, dest.stat().st_size),
        )
        landed.append(record)
        ops.register_file(
            dsn, run_id, record.file_name, role, str(dest), sha256, record.size_bytes,
            expected, record.checksum_ok,
        )

    result = LandingResult(run_id, rule_pack, run_dir, tuple(landed))
    if result.checksums_ok:
        ops.set_run_status(dsn, run_id, "landed")
    else:
        ops.finish_run(dsn, run_id, "failed_checksum")
    return result
