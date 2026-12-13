"""Builders for the drift tests: two deliveries of the telecom fixture, their profiles and an approved previous spec."""

from __future__ import annotations

import csv
import io
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

from conftest import TELECOM, TELECOM_PACK

from pipelineiq.landing import LandedFile, LandingResult
from pipelineiq.profile_inventory import Inventory
from pipelineiq.profiler import profile_run
from pipelineiq.rulepack import DecisionKind, EvidenceKind, Tier
from pipelineiq.spec import (
    ColumnMapping,
    Decision,
    DecisionStatus,
    PipelineSpec,
    RuleBinding,
    SourceSpec,
    Transformation,
    TransformOp,
    content_hash,
    resolve_spec,
)

DATE_FORMAT = "%Y-%m-%d %H:%M:%S"
USED = {("calls.csv", "data"): {"subscriber_id", "call_start", "duration_sec"},
        ("subscribers.csv", "data"): {"subscriber_id", "subscriber_name", "plan"}}


def edit_csv(name: str, change: Callable[[list[str], list[list[str]]], tuple[list[str], list[list[str]]]]) -> str:
    """The fixture file ``name`` with ``change(header, rows)`` applied."""
    rows = list(csv.reader(io.StringIO((TELECOM / name).read_text(encoding="utf-8"))))
    header, body = change(rows[0], rows[1:])
    out = io.StringIO()
    csv.writer(out, lineterminator="\n").writerows([header, *body])
    return out.getvalue()


def renamed(text_name: str, mapping: dict[str, str]) -> str:
    return edit_csv(text_name, lambda h, r: ([mapping.get(c, c) for c in h], r))


def land_and_profile(settings: Any, gate: Any, run_id: str, files: dict[str, str] | None = None) -> dict[str, Any]:
    """Land the fixture (with ``files`` replacing some of them) as ``run_id`` and profile it."""
    run_dir = settings.storage_root / "landing" / f"run_id={run_id}"
    run_dir.mkdir(parents=True)
    for src in sorted(TELECOM.iterdir()):
        (run_dir / src.name).write_text((files or {}).get(src.name, src.read_text(encoding="utf-8")), encoding="utf-8")
    landed = tuple(LandedFile(p.name, "source", p, p, "x", p.stat().st_size, "x", True) for p in sorted(run_dir.iterdir()))
    return profile_run(LandingResult(run_id, TELECOM_PACK, run_dir, landed), settings, gate).profile


def approved_previous_spec(settings: Any, profile: dict[str, Any]) -> dict[str, Any]:
    """A version-1 approved spec of the telecom fixture written with the profile's real table and column ids."""
    inv = Inventory(profile)

    def cid(file: str, name: str) -> str:
        return inv.column_id(file, "data", name)

    def maps(file: str, entity: str, names: list[str]) -> list[ColumnMapping]:
        return [ColumnMapping(column_id=cid(file, n), field=f"{entity}.{n}") for n in names]

    sources = [
        SourceSpec(table_id=inv.table_id("calls.csv", "data"), entity="call_record",
                   mappings=maps("calls.csv", "call_record", ["subscriber_id", "call_start", "duration_sec"]),
                   transformations=[
                       Transformation(op=TransformOp.PARSE_DATETIME, column_id=cid("calls.csv", "call_start"), format=DATE_FORMAT),
                       Transformation(op=TransformOp.TRIM, column_id=cid("calls.csv", "duration_sec")),
                       Transformation(op=TransformOp.CAST_NUMBER, column_id=cid("calls.csv", "duration_sec"))]),
        SourceSpec(table_id=inv.table_id("subscribers.csv", "data"), entity="subscriber",
                   mappings=maps("subscribers.csv", "subscriber", ["subscriber_id", "subscriber_name", "plan"])),
    ]
    bindings = [RuleBinding(rule_id="duration_present", columns={"call_record.duration_sec": [cid("calls.csv", "duration_sec")]}),
                RuleBinding(rule_id="duration_non_negative", columns={"call_record.duration_sec": [cid("calls.csv", "duration_sec")]}),
                RuleBinding(rule_id="subscriber_exists", columns={"call_record.subscriber_id": [cid("calls.csv", "subscriber_id")]})]
    decisions = [Decision(id="D1", kind=DecisionKind.DATE_FORMAT, summary="call_start is year-month-day",
                          chosen="Parse call_start with the detected format.", evidence_kind=EvidenceKind.DECLARED_IN_DATA,
                          evidence_refs=[cid("calls.csv", "call_start")], tier=Tier.HIGH, approval_required=False,
                          status=DecisionStatus.AUTO_ACCEPTED, reasons=["format observed in every value"])]
    spec = PipelineSpec(run_id=profile["run_id"], rule_pack=TELECOM_PACK, targets=["call_record", "subscriber"],
                        sources=sources, rule_bindings=bindings, decisions=decisions)
    doc = resolve_spec(spec, inv)
    doc["version"] = 1
    folder = settings.storage_root / "spec" / f"run_id={doc['run_id']}"
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "pipeline_spec.json").write_text(json.dumps(doc))
    approved = {**doc, "approval": {"content_hash": content_hash(doc), "approvers": [], "finalized_at": "x"}}
    (folder / "pipeline_spec.approved.json").write_text(json.dumps(approved))
    return approved


def two_runs(settings: Any, gate: Any, new_files: dict[str, str] | None = None) -> tuple[dict[str, Any], dict[str, Any]]:
    """(previous profile with its approved spec written, profile of the new delivery)."""
    previous = land_and_profile(settings, gate, "run_a")
    approved_previous_spec(settings, previous)
    return previous, land_and_profile(settings, gate, "run_b", new_files)



