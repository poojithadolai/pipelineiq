"""Generated code store: ``<root>/generated/<fingerprint>/v<N>/{code.py, tests.py, meta.json}``.

The fingerprint hashes the table's profile SCHEMA (format, table name, ordered column names with type hints,
structure key sets) and the contract version, never data values. A version whose tests passed is reused
without any LLM call (generate once, run many).
"""

from __future__ import annotations

import difflib
import hashlib
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from pipelineiq.codegen.contract import CONTRACT_VERSION

GENERATED = "generated"
STATUSES = ("generated", "tests_passed", "failed")


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def table_schema(profile: Mapping[str, Any], source_file: str, table: str) -> dict[str, Any]:
    """Schema facts of one profiled table; no data values and no file name or row counts."""
    from pipelineiq.profile_inventory import _type_hint  # type hint rules live next to the inventory ids

    f = next(f for f in profile["files"] if f["file_name"] == source_file)
    data = f["tables"][table]
    structures = (f.get("observations") or {}).get("structures", {})
    return {
        "format": f["format"],
        "table": table,
        "columns": [[c, _type_hint(s)] for c, s in data["columns"].items()],
        "structure": {path: sorted(sorted(v["keys"]) for v in obs.get("key_set_variants", []))
                      for path, obs in sorted(structures.items())},
    }


def fingerprint(schema: Mapping[str, Any]) -> str:
    text = json.dumps({"contract": CONTRACT_VERSION, "schema": schema}, sort_keys=True, ensure_ascii=False)
    return sha256_text(text)[:16]


@dataclass(frozen=True)
class Version:
    fingerprint: str
    number: int
    path: Path
    meta: dict[str, Any]

    @property
    def code(self) -> str:
        return (self.path / "code.py").read_text(encoding="utf-8")

    @property
    def tests(self) -> str:
        return (self.path / "tests.py").read_text(encoding="utf-8")

    @property
    def status(self) -> str:
        return str(self.meta["status"])


class Registry:
    def __init__(self, storage_root: Path) -> None:
        self.root = storage_root / GENERATED

    def _dir(self, fp: str) -> Path:
        return self.root / fp

    def versions(self, fp: str) -> list[Version]:
        found = []
        for path in self._dir(fp).glob("v*"):
            match = re.fullmatch(r"v(\d+)", path.name)
            if match and (path / "meta.json").is_file():
                found.append(Version(fp, int(match.group(1)), path, json.loads((path / "meta.json").read_text())))
        return sorted(found, key=lambda v: v.number)

    def approved(self, fp: str) -> Version | None:
        """Newest version whose tests passed and whose files still match the recorded hashes."""
        for v in reversed(self.versions(fp)):
            if v.status == "tests_passed" and self._intact(v):
                return v
        return None

    @staticmethod
    def _intact(v: Version) -> bool:
        try:
            return (sha256_text(v.code) == v.meta["sha256"]
                    and sha256_text(v.tests) == v.meta.get("tests_sha256"))
        except OSError:
            return False

    def add(self, fp: str, code: str, tests: str, attempt: int, parent: int | None, table_id: str = "",
            status: str = "generated", kind: str = "bronze", contract: str = CONTRACT_VERSION, logical_id: str = "",
            mode: str = "generated", parent_fingerprint: str | None = None) -> Version:
        number = (self.versions(fp)[-1].number + 1) if self.versions(fp) else 1
        path = self._dir(fp) / f"v{number}"
        path.mkdir(parents=True, exist_ok=False)
        (path / "code.py").write_text(code, encoding="utf-8")
        (path / "tests.py").write_text(tests, encoding="utf-8")
        meta = {"sha256": sha256_text(code), "tests_sha256": sha256_text(tests), "attempt": attempt, "status": status,
                "parent_version": parent, "table_id": table_id, "kind": kind, "contract_version": contract,
                "logical_id": logical_id, "mode": mode, "parent_fingerprint": parent_fingerprint,
                "created_at": datetime.now(UTC).isoformat(timespec="seconds")}
        (path / "meta.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
        return Version(fp, number, path, meta)

    def set_status(self, v: Version, status: str) -> Version:
        if status not in STATUSES:
            raise ValueError(f"status must be one of {STATUSES}")
        meta = {**v.meta, "status": status}
        (v.path / "meta.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
        return Version(v.fingerprint, v.number, v.path, meta)

    def update_meta(self, v: Version, **updates: Any) -> Version:
        meta = {**v.meta, **updates}
        (v.path / "meta.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
        return Version(v.fingerprint, v.number, v.path, meta)

    def record_use(self, v: Version, run_id: str, mode: str) -> Version:
        """How a run obtained this version: ``generated``, ``evolved`` or ``reused`` (meta ``uses``)."""
        return self.update_meta(v, uses={**(v.meta.get("uses") or {}), run_id: mode})

    def parent_candidate(self, kind: str, logical_id: str, contract: str, exclude_fp: str,
                         hint_fp: str | None = None) -> Version | None:
        """The approved version a new schema should EVOLVE from: the version named by ``hint_fp`` (the previous approved
        run's fingerprint of the same logical table), else the newest approved version of the same kind and logical id
        and contract. Never a version of ``exclude_fp`` (that is an exact match, handled as reuse)."""
        if hint_fp and hint_fp != exclude_fp:
            hinted = self.approved(hint_fp)
            if hinted is not None and hinted.meta.get("contract_version", contract) == contract:
                return hinted
        if not logical_id or not self.root.is_dir():
            return None
        found = []
        for folder in self.root.iterdir():
            if folder.name == exclude_fp or not folder.is_dir():
                continue
            v = self.approved(folder.name)
            if v and v.meta.get("kind") == kind and v.meta.get("logical_id") == logical_id \
                    and v.meta.get("contract_version") == contract:
                found.append(v)
        return max(found, key=lambda v: (v.meta.get("created_at", ""), v.number), default=None)

    def record_lineage(self, v: Version, baseline_code: str, parent_label: str) -> Version:
        """Store the unified diff of the code against the version it evolved from (``code.diff``) and its size, and mark the
        version as evolved from ``parent_label`` (``<fingerprint>/v<N>``), also when heals produced it."""
        lines = list(difflib.unified_diff(baseline_code.splitlines(), v.code.splitlines(), fromfile=parent_label,
                                          tofile=f"{v.fingerprint}/v{v.number}", lineterm=""))
        (v.path / "code.diff").write_text("\n".join(lines) + ("\n" if lines else ""), encoding="utf-8")
        added = sum(1 for ln in lines if ln.startswith("+") and not ln.startswith("+++"))
        removed = sum(1 for ln in lines if ln.startswith("-") and not ln.startswith("---"))
        parent_fp, _, parent_no = parent_label.rpartition("/v")
        return self.update_meta(v, mode="evolved", parent_fingerprint=parent_fp,
                                evolved_from={"fingerprint": parent_fp, "version": int(parent_no)},
                                diff_lines={"added": added, "removed": removed})
