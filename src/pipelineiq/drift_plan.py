"""Planner in drift mode: build the next spec from the previous APPROVED spec plus the drift findings, with no LLM.

Unchanged decisions are INHERITED (no re-approval). Every table whose findings touch what the previous spec used gets
ONE approval request that states what changed and the proposed mapping; unused extra columns are auto-accepted and
logged as ignored (kept in Bronze, dropped from Silver because nothing maps them). The result is spec version N+1 with a
diff to version N. Confidence is computed here from the evidence, never reported by a model.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from pipelineiq.agents.planner_agent import spec_path
from pipelineiq.agents.profiler_agent import load_profile
from pipelineiq.codegen.bronze import load_approved_spec
from pipelineiq.codegen.lineage import DRIFT_REPORT, compute_lineage, drift_dir
from pipelineiq.drift import ADDED, FORMAT_CHANGED, REMOVED, RENAMED, STRONG_RENAME_SCORE, detect_drift, used_columns
from pipelineiq.profile_inventory import Inventory
from pipelineiq.rulepack import DecisionKind, EvidenceKind, Tier, load_rule_pack
from pipelineiq.runs import landed_runs
from pipelineiq.settings import Settings
from pipelineiq.spec import (
    ColumnMapping,
    Decision,
    DecisionStatus,
    PipelineSpec,
    RuleBinding,
    SourceSpec,
    Transformation,
    TransformOp,
    resolve_spec,
)
from pipelineiq.spec_approval import finalize_spec

AGENT = "drift"
SPEC_DIFF = "spec_diff.json"
_ID = re.compile(r"(?<![A-Za-z0-9])([CT]\d{2,3})(?![A-Za-z0-9])")
_ID_REF = re.compile(r"^(value:)?[CT]\d")


@dataclass
class DriftOutcome:
    run_id: str
    previous_run_id: str | None
    mode: str  # none | full_planning_required | inherit
    report: dict[str, Any]
    spec_path: Path | None = None
    approval_ids: dict[str, int] = field(default_factory=dict)
    finalized: Path | None = None  # the approved spec when no approval was needed


def previous_approved_run(settings: Settings, run_id: str, rule_pack: str) -> str | None:
    """The newest EARLIER landed run of the same rule pack that has an approved spec and a profile."""
    for candidate in reversed([r for r in landed_runs(settings) if r < run_id]):
        approved = spec_path(settings, candidate, approved=True)
        profile = settings.storage_root / "profile" / f"run_id={candidate}" / "profile.json"
        if approved.is_file() and profile.is_file() and json.loads(approved.read_text("utf-8")).get("rule_pack") == rule_pack:
            return candidate
    return None


def _remap_ref(ref: str, ids: Mapping[str, str | None]) -> str:
    return _ID.sub(lambda m: ids.get(m.group(1)) or m.group(1), ref) if _ID_REF.match(ref.strip()) else ref


def _summary(table_id: str, findings: list[Mapping[str, Any]]) -> str:
    parts = []
    for f in findings:
        if f["type"] == RENAMED:
            parts.append(f"{f['from']} -> {f['to']} (renamed, score {f['score']})")
        elif f["type"] == REMOVED:
            parts.append(f"{f['column']} removed")
        elif f["type"] == FORMAT_CHANGED:
            parts.append(f"{f['column']} format {f['from']} -> {f['to']}")
        elif f["type"] == "TYPE_CHANGED":
            parts.append(f"{f['column']} type {f['from']} -> {f['to']}")
    return f"{table_id} schema drift: " + "; ".join(parts)


def _finding_reason(f: Mapping[str, Any]) -> str:
    if f["type"] == RENAMED:
        evidence = ", ".join(f"{k} {v}" for k, v in f["evidence"].items())
        return (f"COLUMN_RENAMED_CANDIDATE {f['from']} -> {f['to']}: same inferred type ({f['type_hint']}), "
                f"score {f['score']} ({evidence})")
    if f["type"] == REMOVED:
        return f"COLUMN_REMOVED {f['column']}: the previous spec used it and no added column resembles it"
    return f"{f['type']} {f.get('column', '')}: {f.get('from')} -> {f.get('to')}"


def _tier(findings: list[Mapping[str, Any]]) -> Tier:
    """MEDIUM only when every finding is a strong rename candidate; anything else is LOW."""
    strong = all(f["type"] == RENAMED and f["score"] >= STRONG_RENAME_SCORE for f in findings)
    return Tier.MEDIUM if strong and findings else Tier.LOW


def build_next_spec(settings: Settings, run_id: str, previous_run: str, previous_doc: Mapping[str, Any],
                    previous_profile: Mapping[str, Any], profile: Mapping[str, Any],
                    report: Mapping[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    """(spec document of the new run, diff to the previous document). Pure: no files, no ops."""
    old_inv, new_inv = Inventory(previous_profile), Inventory(profile)
    table_map: dict[str, str] = {}
    renames: dict[str, dict[str, str]] = {}  # new table id -> {old column: new column}
    findings_of: dict[str, list[Mapping[str, Any]]] = {}
    for t in report["tables"]:
        old_tid = old_inv.table_id(t["previous"]["source_file"], t["previous"]["table"])
        new_tid = new_inv.table_id(t["current"]["source_file"], t["current"]["table"])
        table_map[old_tid] = new_tid
        findings_of[new_tid] = t["findings"]
        renames[new_tid] = {f["from"]: f["to"] for f in t["findings"] if f["type"] == RENAMED}
    col_map: dict[str, str | None] = {}
    for c in old_inv.columns:
        new_tid = table_map[c.table_id]
        new_entry = new_inv.table_by_id[new_tid]
        name = renames[new_tid].get(c.column, c.column)
        col_map[c.id] = new_inv.column_id(new_entry.source_file, new_entry.table, name)
    ids = {**table_map, **col_map}

    def col(cid: str) -> str | None:
        return col_map.get(cid)

    sources: list[SourceSpec] = []
    dropped: list[str] = []
    for s in previous_doc["sources"]:
        new_tid = table_map[s["table_id"]]
        mappings = []
        for m in s["mappings"]:
            if col(m["column_id"]):
                mappings.append(ColumnMapping(column_id=col(m["column_id"]), field=m["field"]))
            else:
                dropped.append(f"{new_tid}: {m['field']} lost its column {m['column']}")
        transformations = []
        for t in s["transformations"]:
            cid = col(t["column_id"])
            unit, canon = t.get("unit_source"), t.get("canonical_column_id")
            if not cid or (unit and not col(unit)) or (canon and not col(canon)):
                continue
            body = {k: v for k, v in t.items() if k in Transformation.model_fields}
            body.update(column_id=cid, unit_source=col(unit) if unit else None,
                        canonical_column_id=col(canon) if canon else None)
            transformations.append(Transformation.model_validate(body))
        for f in findings_of[new_tid]:  # a changed datetime format: also parse the newly detected ones
            if f["type"] == FORMAT_CHANGED and f["touches_spec"]:
                cid = new_inv.column_id(profile_file(new_inv, new_tid), profile_table(new_inv, new_tid), f["column"])
                known = {t.format for t in transformations if t.op is TransformOp.PARSE_DATETIME and t.column_id == cid}
                transformations += [Transformation(op=TransformOp.PARSE_DATETIME, column_id=cid, format=fmt)
                                    for fmt in f["to"] if fmt not in known]
        mapped = {m.field for m in mappings}
        lost = [m["field"] for m in s["mappings"] if m["field"] not in mapped]
        sources.append(SourceSpec(table_id=new_tid, entity=s.get("entity"), mappings=mappings,
                                  absent_fields=list(dict.fromkeys([*s.get("absent_fields", []), *lost])),
                                  transformations=transformations))
    bindings = [RuleBinding(rule_id=b["rule_id"], parameters=b.get("parameters", {}),
                            columns={f: [c for c in (col(i) for i in cids) if c] for f, cids in b["columns"].items()})
                for b in previous_doc["rule_bindings"]]
    decisions: list[Decision] = []
    for d in previous_doc["decisions"]:
        body = {k: v for k, v in d.items() if k in Decision.model_fields}
        body.update(evidence_refs=[_remap_ref(r, ids) for r in d["evidence_refs"]], status=DecisionStatus.INHERITED,
                    approval_required=False,
                    reasons=[*d.get("reasons", []), f"inherited from run {previous_run} decision {d['id']} "
                                                    f"(was {d['status']}, tier {d['tier']})"])
        decisions.append(Decision.model_validate(body))

    new_ids: list[str] = []
    for tid, findings in findings_of.items():
        entry = new_inv.table_by_id[tid]
        needing = [f for f in findings if f["requires_approval"]]
        ignored = [f for f in findings if f["type"] in (ADDED, REMOVED, RENAMED) and not f["requires_approval"]]
        cids = lambda names: [new_inv.column_id(entry.source_file, entry.table, n) for n in names]  # noqa: E731
        if needing:
            touched = [n for f in needing for n in (f.get("to"), f.get("column")) if n]
            proposed = "; ".join(_summary(tid, [f]).split(": ", 1)[1] for f in needing)
            decisions.append(Decision(
                id=f"DR_{tid}", kind=DecisionKind.SCHEMA_DRIFT_MAPPING, summary=_summary(tid, needing),
                chosen=f"Apply the proposed mapping: {proposed}.",
                alternatives=["Treat each changed column as unrelated: the old column is removed (its field becomes "
                              "absent in Silver) and the new column is ignored",
                              "Do not process this delivery; keep the previous schema"],
                evidence_kind=EvidenceKind.INFERRED, evidence_refs=[tid, *[c for c in cids(touched) if c]],
                tier=_tier(needing), approval_required=True, reasons=[_finding_reason(f) for f in needing],
                status=DecisionStatus.PENDING_APPROVAL))
            new_ids.append(f"DR_{tid}")
        if ignored:
            names = [f.get("to") or f["column"] for f in ignored]
            decisions.append(Decision(
                id=f"DX_{tid}", kind=DecisionKind.SCHEMA_DRIFT_MAPPING,
                summary=f"{tid}: columns not used by any mapping or rule are ignored: {', '.join(names)}",
                chosen="Keep them in Bronze; Silver does not map them, so they are dropped there.",
                evidence_kind=EvidenceKind.INFERRED, evidence_refs=[tid, *[c for c in cids(names) if c]],
                tier=Tier.HIGH, approval_required=False,
                reasons=[f"{f['type']} {f.get('to') or f['column']}: no mapping, transformation or rule uses it -> ignored"
                         for f in ignored], status=DecisionStatus.AUTO_ACCEPTED))
            new_ids.append(f"DX_{tid}")

    spec = PipelineSpec(run_id=run_id, rule_pack=previous_doc["rule_pack"], targets=previous_doc["targets"],
                        sources=sources, rule_bindings=bindings, decisions=decisions)
    doc = resolve_spec(spec, new_inv)
    version = int(previous_doc.get("version", 1)) + 1
    doc.update(version=version, parent={"run_id": previous_run, "version": version - 1,
                                         "content_hash": (previous_doc.get("approval") or {}).get("content_hash")})
    return doc, spec_diff(previous_doc, doc, previous_run, new_ids, dropped, report)


def profile_file(inv: Inventory, table_id: str) -> str:
    return inv.table_by_id[table_id].source_file


def profile_table(inv: Inventory, table_id: str) -> str:
    return inv.table_by_id[table_id].table


def spec_diff(old: Mapping[str, Any], new: Mapping[str, Any], previous_run: str, new_decision_ids: list[str],
              dropped: list[str], report: Mapping[str, Any]) -> dict[str, Any]:
    """What changed between spec version N (previous run) and N+1: per table the changed mappings, the columns that
    appeared or went away, and which decisions were inherited, added or need approval."""
    old_by_table = {(s["source_file"], s["table"]): s for s in old["sources"]}
    tables = []
    for t in report["tables"]:
        before = old_by_table[(t["previous"]["source_file"], t["previous"]["table"])]
        after = next(s for s in new["sources"] if (s["source_file"], s["table"]) == (t["current"]["source_file"], t["current"]["table"]))
        was = {m["field"]: m["column"] for m in before["mappings"]}
        now = {m["field"]: m["column"] for m in after["mappings"]}
        tables.append({
            "table_id": after["table_id"], "previous_table_id": before["table_id"], "source_file": after["source_file"],
            "mappings_changed": [{"field": f, "from": was.get(f), "to": now.get(f)} for f in sorted({*was, *now}) if was.get(f) != now.get(f)],
            "transformations_added": [{"op": x["op"], "column": x.get("column"), "format": x.get("format")} for x in after["transformations"]
                                      if x not in before["transformations"] and not any(
                                          x.get("op") == y.get("op") and x.get("column") == y.get("column") and x.get("format") == y.get("format")
                                          for y in before["transformations"])],
            "columns_added": [f["column"] for f in t["findings"] if f["type"] == ADDED],
            "columns_removed": [f["column"] for f in t["findings"] if f["type"] == REMOVED],
        })
    required = [d["id"] for d in new["decisions"] if d["approval_required"]]
    return {"from": {"run_id": previous_run, "version": new["parent"]["version"], "content_hash": new["parent"]["content_hash"]},
            "to": {"run_id": new["run_id"], "version": new["version"]}, "tables": tables,
            "decisions": {"inherited": [d["id"] for d in new["decisions"] if d["status"] == DecisionStatus.INHERITED.value],
                          "new": new_decision_ids, "requiring_approval": required},
            "dropped": dropped}


def plan_drift(settings: Settings, ops: Any, run_id: str, emit: Callable[[str], None] = print) -> DriftOutcome:
    """Detect drift against the previous approved run and, when the sources still pair up, write the next spec draft,
    open ONE approval request per changed table and finalize at once when nothing needs a human."""
    dsn = settings.ops_db_dsn
    profile = load_profile(settings, run_id)
    folder = drift_dir(settings, run_id)
    folder.mkdir(parents=True, exist_ok=True)
    previous_run = previous_approved_run(settings, run_id, profile["rule_pack"])

    def save(report: dict[str, Any]) -> None:
        (folder / DRIFT_REPORT).write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")

    if previous_run is None:
        report = {"run_id": run_id, "previous_run_id": None, "mode": "none",
                  "reason": "no earlier approved run of this rule pack: full planning (profiler agent and planner) is needed"}
        save(report)
        emit(report["reason"])
        return DriftOutcome(run_id, None, "none", report)
    previous_doc = load_approved_spec(settings, previous_run)
    previous_profile = load_profile(settings, previous_run)
    report = {"run_id": run_id, "previous_run_id": previous_run,
              **detect_drift(previous_profile, profile, used_columns(previous_doc))}
    ops.log_agent_action(dsn, run_id, AGENT, "drift_detected", {"previous_run": previous_run, "mode": report["mode"],
                                                                **report["totals"]}, "ok")
    if report["mode"] != "inherit":
        save(report)
        emit("drift mode not possible (" + "; ".join(report["problems"]) + "): full planning is needed")
        return DriftOutcome(run_id, previous_run, report["mode"], report)
    pack = load_rule_pack(settings.project_root / "rulepacks" / profile["rule_pack"])
    doc, diff = build_next_spec(settings, run_id, previous_run, previous_doc, previous_profile, profile, report)
    report["lineage"] = compute_lineage(previous_doc, previous_profile, pack)
    save(report)
    path = spec_path(settings, run_id)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(doc, indent=2, ensure_ascii=False), encoding="utf-8")
    (path.parent / SPEC_DIFF).write_text(json.dumps(diff, indent=2, ensure_ascii=False), encoding="utf-8")
    inherited = [d["id"] for d in doc["decisions"] if d["status"] == DecisionStatus.INHERITED.value]
    ops.log_agent_action(dsn, run_id, AGENT, "decisions_inherited", {"from_run": previous_run, "decisions": inherited}, "ok")
    approvals: dict[str, int] = {}
    for d in doc["decisions"]:
        if d["approval_required"]:
            approvals[d["id"]] = ops.create_approval_request(
                dsn, run_id, d["id"], d["summary"], d["evidence_refs"] + d["reasons"],
                {"chosen": d["chosen"], "tier": d["tier"], "kind": d["kind"]}, d["alternatives"])
        elif d["id"].startswith("DX_"):
            for reason in d["reasons"]:
                ops.log_agent_action(dsn, run_id, AGENT, "ignored_extra_column",
                                     {"decision": d["id"], "reason": reason,
                                      "treatment": "kept in Bronze, dropped from Silver (no mapping uses it)"}, "ok")
    ops.log_agent_action(dsn, run_id, AGENT, "save_spec", {"path": str(path), "version": doc["version"],
                                                           "inherited": len(inherited), "approvals": len(approvals)}, "ok")
    outcome = DriftOutcome(run_id, previous_run, "inherit", report, path, approvals)
    if not approvals:
        outcome.finalized = finalize_spec(ops, dsn, settings, run_id)
    return outcome
