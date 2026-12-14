"""Run report: ONE self-contained HTML file built only from the lake, the ops database and the reconciliation files.

No LLM, no answer key, no hand-typed numbers. Every free-text value that could carry personal data (quarantine raw
values, decision summaries and comments) goes through ``mask`` (the project's masking gate) before it is written.
"""

from __future__ import annotations

import json
from collections import Counter, defaultdict
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from html import escape
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from pipelineiq.codegen.lineage import DRIFT_REPORT, drift_dir
from pipelineiq.codegen.registry import Registry
from pipelineiq.confidence import POINT_IN_TIME_NOTE
from pipelineiq.settings import Settings

Mask = Callable[[str], str]
EXAMPLES_PER_REASON = 2
LLM_ACTIONS = ("llm_call", "agent_step")
STAGES = ("profiler_agent", "planner", "bronze", "silver", "gold", "other")
POINT_IN_TIME_LABEL = "not applicable (point-in-time field)"
LOOP_AGENTS = {"bronze_loop": "bronze", "silver_loop": "silver", "gold_loop": "gold"}


def stage_of_agent(agent: str) -> str:
    """Pipeline stage an agent belongs to (agents are named after their stage; Bronze uses the plain names)."""
    if agent.startswith("silver"):
        return "silver"
    if agent.startswith("gold"):
        return "gold"
    if agent in ("profiler", "planner"):
        return "profiler_agent" if agent == "profiler" else "planner"
    if agent in ("code_generator", "test_generator", "healer", "bronze_loop"):
        return "bronze"
    return "other"


def _json(path: Path) -> dict[str, Any] | None:
    return json.loads(path.read_text(encoding="utf-8")) if path.is_file() else None


def _layer(settings: Settings, layer: str, run_id: str) -> Path:
    return settings.storage_root / layer / f"run_id={run_id}"


def _tokens(a: Mapping[str, Any]) -> int:
    return int((a["detail"] or {}).get("tokens") or 0)


def llm_usage(actions: list[Mapping[str, Any]]) -> dict[str, dict[str, int]]:
    """Calls and tokens per stage over ALL attempts (failed, rejected and healed ones included): every logged call
    that spent tokens."""
    usage: dict[str, dict[str, int]] = {s: {"calls": 0, "tokens": 0} for s in STAGES}
    for a in actions:
        if a["action"] in LLM_ACTIONS and _tokens(a) > 0:
            stage = stage_of_agent(a["agent"])
            usage[stage]["calls"] += 1
            usage[stage]["tokens"] += _tokens(a)
    return {s: u for s, u in usage.items() if u["calls"]}


def _unit(detail: Mapping[str, Any]) -> str:
    return str(detail.get("table_id") or detail.get("entity"))


def _terminal(action: str) -> bool:
    return action.endswith(("_written", "_generation_failed")) or action in ("registry_reuse", "reconciliation")


def generation_windows(actions: list[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """The generating invocation of every written version: the LLM calls of its stage since the previous unit finished
    (units run one after another), for written actions that made calls."""
    windows: list[dict[str, Any]] = []
    last_fp: dict[tuple[str, str], str] = {}
    start = 0
    for i, a in enumerate(actions):
        stage = LOOP_AGENTS.get(a["agent"])
        if not stage:
            continue
        detail = a["detail"] or {}
        if a["action"] in ("generate_code", "registry_reuse", "evolve_start"):
            last_fp[(stage, _unit(detail))] = str(detail.get("fingerprint"))
        if not _terminal(a["action"]):
            continue
        if a["action"].endswith("_written") and int(detail.get("llm_calls") or 0) > 0:
            spent = [x for x in actions[start:i] if x["action"] in LLM_ACTIONS and _tokens(x) > 0
                     and stage_of_agent(x["agent"]) == stage]
            windows.append({"stage": stage, "unit": _unit(detail), "version": detail.get("version"),
                            "fingerprint": last_fp.get((stage, _unit(detail))), "calls": len(spent),
                            "tokens": sum(_tokens(x) for x in spent)})
        start = i + 1
    return windows


def generation_cost(settings: Settings, actions: list[Mapping[str, Any]], versions: list[dict[str, Any]]) -> dict[str, Any]:
    """One-time cost of the versions now in use: the generating invocation (with its heals) of each version that the
    registry still holds as passed. Versions generated in an earlier run are not in this run's log and are listed."""
    registry = Registry(settings.storage_root)
    windows = generation_windows(actions)
    per_stage: dict[str, dict[str, int]] = {}
    missing: list[str] = []
    for v in versions:
        held = next((x for x in registry.versions(str(v["fingerprint"])) if x.number == v["version"]), None) \
            if v.get("fingerprint") else None
        found = [w for w in windows if (w["stage"], w["unit"], w["version"], w["fingerprint"]) ==
                 (v["stage"], v["unit"], v["version"], v["fingerprint"])]
        if held is None or held.status != "tests_passed" or not found:
            missing.append(f"{v['stage']}/{v['unit']}")
            continue
        cell = per_stage.setdefault(v["stage"], {"calls": 0, "tokens": 0})
        cell["calls"] += found[-1]["calls"]
        cell["tokens"] += found[-1]["tokens"]
    return {"per_stage": per_stage, "calls": sum(c["calls"] for c in per_stage.values()),
            "tokens": sum(c["tokens"] for c in per_stage.values()), "not_in_log": missing}


def code_versions(actions: list[Mapping[str, Any]], recon: Mapping[str, Mapping[str, Any] | None]) -> list[dict[str, Any]]:
    """The generated-code version used per unit (the last *_written action) and how it was obtained this run."""
    latest: dict[tuple[str, str], dict[str, Any]] = {}
    last_fp: dict[tuple[str, str], str] = {}
    for a in actions:
        stage = LOOP_AGENTS.get(a["agent"])
        if not stage:
            continue
        detail = a["detail"] or {}
        if a["action"] in ("generate_code", "registry_reuse", "evolve_start"):
            last_fp[(stage, _unit(detail))] = str(detail.get("fingerprint"))
        if a["action"].endswith("_written"):
            latest[(stage, _unit(detail))] = {**detail, "fingerprint": last_fp.get((stage, _unit(detail)))}
    generation: dict[tuple[str, str], str] = {}
    for t in (recon.get("bronze") or {}).get("tables", []):
        generation[("bronze", t["table_id"])] = t.get("generation", "")
    for e in (recon.get("silver") or {}).get("entities", []):
        generation[("silver", e["entity"])] = e.get("generation", "")
    for name, o in ((recon.get("gold") or {}).get("outputs") or {}).items():
        generation[("gold", name)] = o.get("generation", "")
    return [{"stage": stage, "unit": unit, "version": d.get("version"), "attempts": d.get("attempts"),
             "llm_calls": d.get("llm_calls"), "fingerprint": d.get("fingerprint"),
             "generation": generation.get((stage, unit), "")}
            for (stage, unit), d in sorted(latest.items())]


def reconciliation_rows(bronze: Mapping[str, Any] | None, silver: Mapping[str, Any] | None) -> dict[str, Any]:
    """Per source table: landed = bronze = silver + quarantine, and the totals."""
    sil: dict[str, Mapping[str, Any]] = {}
    for e in (silver or {}).get("entities", []):
        for t in e.get("tables", []):
            sil[t["table_id"]] = {**t, "entity": e["entity"]}
    rows = []
    for t in (bronze or {}).get("tables", []):
        s = sil.get(t["table_id"])
        kept = None if s is None else s["silver_rows"] + s["quarantine_rows"]
        rows.append({"table_id": t["table_id"], "source": f"{t['source_file']} / {t['table']}", "entity": (s or {}).get("entity"),
                     "landed": t["landed_rows"], "bronze": t["bronze_rows"],
                     "silver": None if s is None else s["silver_rows"],
                     "quarantine": None if s is None else s["quarantine_rows"],
                     "balanced": t["landed_rows"] == t["bronze_rows"] and (s is None or kept == t["bronze_rows"])})
    return {"rows": rows, "landed": (bronze or {}).get("total_landed_rows"), "bronze": (bronze or {}).get("total_bronze_rows"),
            "silver": (silver or {}).get("total_silver_rows"), "quarantine": (silver or {}).get("total_quarantine_rows")}


def gold_summary(gold: Mapping[str, Any] | None) -> dict[str, Any] | None:
    """Energy conservation (silver total vs every output that totals the measure) and gap counts per reason."""
    if not gold:
        return None
    outputs = gold.get("outputs") or {}
    totals = {name: o["total"] for name, o in outputs.items() if "intervals_present" in o and "total" in o
              and "energy" not in o}
    gaps = next((o for o in outputs.values() if "by_reason" in o), None)
    quality = {name: {"days": o["days"], "complete": o["days_complete"], "incomplete": o["days_incomplete"]}
               for name, o in outputs.items() if "days_complete" in o}
    return {"status": gold.get("status"), "period": gold.get("period"), "silver_total": gold.get("silver_total"),
            "silver_total_on_grid": gold.get("silver_total_on_grid"),
            "silver_rows_outside_grid": gold.get("silver_rows_outside_grid"), "output_totals": totals,
            "expected_slots": gold.get("expected_slots"), "present_slots": gold.get("present_slots"),
            "missing_slots": gold.get("missing_slots"), "gap_reasons": (gaps or {}).get("by_reason") or {},
            "quality": quality, "problems": gold.get("problems") or []}


def quarantine_examples(settings: Settings, run_id: str, mask: Mask) -> dict[str, Any]:
    """Counts per reason code (from the written files) and two masked example records for each."""
    counts: Counter[str] = Counter()
    examples: dict[str, list[dict[str, str]]] = defaultdict(list)
    folder = _layer(settings, "quarantine", run_id)
    for path in sorted(folder.glob("*.parquet")) if folder.is_dir() else []:
        for row in pq.read_table(path).to_pylist():
            code = row["reason_code"]
            counts[code] += 1
            if len(examples[code]) < EXAMPLES_PER_REASON:
                examples[code].append({"record_ref": row["record_ref"], "rules": ", ".join(row.get("rule_ids") or []),
                                       "raw": mask(row.get("raw_values") or "")})
    ordered = sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))
    return {"counts": dict(ordered), "examples": {code: examples[code] for code, _ in ordered}}


def is_point_in_time(decision: Mapping[str, Any]) -> bool:
    """An auto-accepted decision the policy scope exempted because its field is a point in time, not an interval."""
    return decision.get("status") == "auto_accepted" and any(POINT_IN_TIME_NOTE in r for r in decision.get("reasons") or [])


def human_decisions(requests: list[Mapping[str, Any]], spec: Mapping[str, Any] | None, mask: Mask) -> dict[str, Any]:
    """The approval log lists only decisions that required approval (an old request row of an auto-accepted decision is
    ignored); auto-accepted decisions go to their own table with their confidence."""
    decisions = (spec or {}).get("decisions")
    required = None if decisions is None else {d["id"] for d in decisions if d.get("approval_required")}
    log = [{"decision_id": r["decision_id"], "summary": mask(str(r["summary"])), "status": r["status"],
            "by": r.get("decided_by"), "at": r.get("decided_at"), "comment": mask(r["comment"]) if r.get("comment") else ""}
           for r in requests if required is None or r["decision_id"] in required]
    auto = [{"id": d["id"], "kind": d["kind"], "summary": mask(d["summary"]),
             "tier": POINT_IN_TIME_LABEL if is_point_in_time(d) else d["tier"],
             "reason": (d.get("reasons") or [""])[-1]}
            for d in decisions or [] if d.get("status") == "auto_accepted"]
    return {"log": log, "auto_accepted": auto}


def _finding_text(f: Mapping[str, Any]) -> str:
    kind = f["type"]
    if kind == "COLUMN_RENAMED_CANDIDATE":
        return f"{f['from']} -> {f['to']} (score {f['score']}, {f['type_hint']})"
    if kind in ("TYPE_CHANGED", "FORMAT_CHANGED"):
        return f"{f['column']}: {f['from']} -> {f['to']}"
    if kind == "ROWCOUNT_CHANGED":
        return f"rows {f['from']} -> {f['to']}"
    return str(f.get("column"))


def drift_section(settings: Settings, ops: Any, run_id: str, actions: list[Mapping[str, Any]],
                  versions: list[dict[str, Any]], spec: Mapping[str, Any] | None, mask: Mask) -> dict[str, Any] | None:
    """Findings, the approval, inherited vs changed decisions, the code evolution (diff size, tokens) against what a
    fresh generation of the same code cost in the previous run. None when the run has no drift report."""
    report = _json(drift_dir(settings, run_id) / DRIFT_REPORT)
    if report is None:
        return None
    out: dict[str, Any] = {"mode": report["mode"], "previous_run": report.get("previous_run_id"),
                           "note": report.get("reason") or "; ".join(report.get("problems") or []), "findings": [],
                           "decisions": {}, "evolution": [], "spec_version": (spec or {}).get("version"),
                           "parent": (spec or {}).get("parent")}
    for t in report.get("tables", []):
        out["findings"] += [{"table": t["current"]["table"], "file": t["current"]["source_file"], "type": f["type"],
                             "detail": _finding_text(f), "approval": f["requires_approval"]} for f in t["findings"]]
    if report["mode"] != "inherit" or spec is None:
        return out
    diff = _json(_layer(settings, "spec", run_id) / "spec_diff.json") or {}
    d = diff.get("decisions", {})
    requests = {r["decision_id"]: r for r in ops.list_approval_requests(settings.ops_db_dsn, run_id)}
    out["decisions"] = {
        "inherited": len(d.get("inherited", [])), "new": d.get("new", []),
        "changed": [{"id": x["id"], "summary": mask(x["summary"]), "status": (requests.get(x["id"]) or {}).get("status", x["status"]),
                     "tier": x["tier"], "by": (requests.get(x["id"]) or {}).get("decided_by"),
                     "at": (requests.get(x["id"]) or {}).get("decided_at")}
                    for x in spec["decisions"] if x["approval_required"]]}
    out["spec_diff"] = diff.get("tables", [])
    windows = generation_windows(actions)
    previous = generation_windows(ops.list_agent_actions(settings.ops_db_dsn, report["previous_run_id"]))
    registry = Registry(settings.storage_root)
    for v in versions:
        start = next((a["detail"] for a in actions if LOOP_AGENTS.get(a["agent"]) == v["stage"] and a["action"] == "evolve_start"
                      and (a["detail"] or {}).get("fingerprint") == v["fingerprint"]), None)
        if start is None:
            continue
        held = next((x for x in registry.versions(str(v["fingerprint"])) if x.number == v["version"]), None)
        spent = next((w for w in reversed(windows) if (w["stage"], w["unit"], w["version"], w["fingerprint"]) ==
                      (v["stage"], v["unit"], v["version"], v["fingerprint"])), None)
        fresh = next((w for w in reversed(previous) if (w["stage"], w["fingerprint"]) == (v["stage"], start["parent_fingerprint"])), None)
        fell_back = any(a["action"] == "evolution_failed_fallback" and (a["detail"] or {}).get("table_id", (a["detail"] or {}).get("entity")) == v["unit"]
                        for a in actions)
        out["evolution"].append({
            "stage": v["stage"], "unit": v["unit"], "parent": f"{start['parent_fingerprint'][:8]}/v{start['parent_version']}",
            "version": v["version"], "heals": v["attempts"], "mode": "generated (evolution failed)" if fell_back else "evolved",
            "diff": (held.meta.get("diff_lines") if held else None), "tokens": spent["tokens"] if spent else None,
            "fresh_estimate": fresh["tokens"] if fresh else None})
    return out


def _equivalence(settings: Settings, run_id: str, mask: Mask) -> dict[str, Any] | None:
    """equivalence.json of the run (written by compare_runs.py) with its free text masked."""
    eq = _json(_layer(settings, "report", run_id) / "equivalence.json")
    if eq is None:
        return None
    eq["differences"] = [mask(x) for x in eq["differences"]]
    return eq


def collect(settings: Settings, ops: Any, run_id: str, mask: Mask) -> dict[str, Any]:
    """Everything the report shows, read from the lake, the ops database and the reconciliation files."""
    dsn = settings.ops_db_dsn
    recon = {layer: _json(_layer(settings, layer, run_id) / "reconciliation.json") for layer in ("bronze", "silver", "gold")}
    spec = _json(_layer(settings, "spec", run_id) / "pipeline_spec.approved.json")
    actions = ops.list_agent_actions(dsn, run_id)
    silver = recon["silver"] or {}
    versions = code_versions(actions, recon)
    return {
        "run_id": run_id, "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "rule_pack": (spec or {}).get("rule_pack"),
        "sources": ops.list_source_files(dsn, run_id),
        "approval": (spec or {}).get("approval"),
        "llm": llm_usage(actions), "versions": versions, "generation_cost": generation_cost(settings, actions, versions),
        "layers": {k: (v or {}).get("status", "missing") if v else "missing" for k, v in recon.items()},
        "reconciliation": reconciliation_rows(recon["bronze"], recon["silver"]),
        "gold": gold_summary(recon["gold"]),
        "quarantine": quarantine_examples(settings, run_id, mask),
        "flags": silver.get("flags") or {},
        "decisions": human_decisions(ops.list_approval_requests(dsn, run_id), spec, mask),
        "equivalence": _equivalence(settings, run_id, mask),
        "drift": drift_section(settings, ops, run_id, actions, versions, spec, mask),
    }


CSS = """
:root{color-scheme:light dark;--bg:#fff;--fg:#1d2733;--mute:#5b6775;--line:#d9dee5;--ok:#1a7f4b;--bad:#b3261e;--card:#f5f7fa}
@media (prefers-color-scheme:dark){:root{--bg:#14181d;--fg:#e6e9ee;--mute:#9aa5b1;--line:#2b333c;--ok:#4cc38a;--bad:#ff6b61;--card:#1c222a}}
*{box-sizing:border-box}body{margin:0;padding:16px;background:var(--bg);color:var(--fg);font:15px/1.45 system-ui,sans-serif;max-width:1000px;margin-inline:auto}
h1{font-size:1.4rem;margin:.2em 0}h2{font-size:1.1rem;margin:1.6em 0 .5em;border-bottom:1px solid var(--line);padding-bottom:.2em}
.mute{color:var(--mute);font-size:.9em}.wrap{overflow-x:auto}table{border-collapse:collapse;width:100%;font-size:.9em}
th,td{border-bottom:1px solid var(--line);padding:5px 8px;text-align:left;vertical-align:top}th{color:var(--mute);font-weight:600}
td.n,th.n{text-align:right;font-variant-numeric:tabular-nums}.ok{color:var(--ok);font-weight:600}.bad{color:var(--bad);font-weight:600}
.cards{display:flex;flex-wrap:wrap;gap:8px}.card{background:var(--card);border-radius:8px;padding:8px 12px;min-width:120px}
.card b{display:block;font-size:1.2rem}code,pre{font:12px/1.4 ui-monospace,monospace;word-break:break-all;white-space:pre-wrap}
"""


def _fmt(v: Any, digits: int = 4) -> str:
    if v is None:
        return "-"
    return f"{v:,.{digits}f}" if isinstance(v, float) else (f"{v:,}" if isinstance(v, int) and not isinstance(v, bool) else str(v))


def _table(head: list[str], rows: list[list[Any]], numeric: frozenset[int] | set[int] = frozenset()) -> str:
    th = "".join(f'<th class="n">{escape(h)}</th>' if i in numeric else f"<th>{escape(h)}</th>" for i, h in enumerate(head))
    body = "".join("<tr>" + "".join(
        f'<td class="n">{c if isinstance(c, _Html) else escape(_fmt(c))}</td>' if i in numeric
        else f"<td>{c if isinstance(c, _Html) else escape(_fmt(c))}</td>" for i, c in enumerate(r)) + "</tr>" for r in rows)
    return f'<div class="wrap"><table><tr>{th}</tr>{body}</table></div>' if rows else '<p class="mute">none</p>'


class _Html(str):
    """Markup that is already escaped."""


def _status(ok: bool | None, yes: str = "OK", no: str = "FAILED") -> _Html:
    if ok is None:
        return _Html('<span class="mute">not available</span>')
    return _Html(f'<span class="{"ok" if ok else "bad"}">{yes if ok else no}</span>')


def render_html(d: Mapping[str, Any]) -> str:
    out: list[str] = []
    add = out.append
    layers = d["layers"]
    add(f"<h1>Run report: {escape(d['run_id'])}</h1>")
    add(f'<p class="mute">rule pack {escape(str(d["rule_pack"] or "-"))} · generated {escape(d["generated_at"])} · '
        "built only from the lake, the ops database and reconciliation files</p>")
    add('<div class="cards">' + "".join(
        f'<div class="card">{escape(k)}<b>{_status(None if v == "missing" else v == "ok", "OK", escape(v).upper())}</b></div>'
        for k, v in layers.items()) + "</div>")

    add("<h2>Run summary</h2>")
    add("<h3>Sources</h3>" + _table(["file", "role", "bytes", "sha256", "checksum"], [
        [s["file_name"], s["role"], s["size_bytes"], s["sha256"][:12], _status(s["checksum_ok"], "match", "MISMATCH")]
        for s in d["sources"]], {2}))
    ap = d["approval"]
    if ap:
        add(f'<h3>Spec approval</h3><p class="mute">content hash <code>{escape(str(ap.get("content_hash", ""))[:16])}</code></p>')
        add(_table(["decision", "status", "by", "at"], [[a["decision_id"], a["status"], a.get("decided_by"), a.get("decided_at")]
                                                        for a in ap.get("approvers", [])]))
    else:
        add('<h3>Spec approval</h3><p class="mute">no approved spec for this run</p>')
    llm, cost = d["llm"], d["generation_cost"]
    add("<h3>LLM calls and tokens per stage</h3>" + _table(["stage", "calls", "tokens"], [
        [s, u["calls"], u["tokens"]] for s, u in llm.items()] + ([
        ["total: all attempts including failed ones", sum(u["calls"] for u in llm.values()),
         sum(u["tokens"] for u in llm.values())],
        ["one-time generation cost of the versions now in use", cost["calls"], cost["tokens"]]] if llm else []), {1, 2}))
    detail = ", ".join(f"{s} {_fmt(c['tokens'])}" for s, c in cost["per_stage"].items())
    note = ("The last line counts, for each version the registry still holds as passed, the generating invocation "
            "(code, tests and its heals) and nothing from abandoned attempts" + (f" ({detail})" if detail else "") + ".")
    if cost["not_in_log"]:
        note += f" Generated in an earlier run, not in this log: {', '.join(cost['not_in_log'])}."
    add(f'<p class="mute">{escape(note)}</p>')
    add("<h3>Generated code in use</h3>" + _table(["stage", "unit", "version (incl. failed attempts)", "this run", "heals", "llm calls"], [
        [v["stage"], v["unit"], v["version"], v["generation"], v["attempts"], v["llm_calls"]] for v in d["versions"]], {2, 4, 5}))

    rec = d["reconciliation"]
    add("<h2>Reconciliation</h2><p>Landed = Bronze = Silver + quarantine, per source table.</p>")
    add(_table(["table", "source", "entity", "landed", "bronze", "silver", "quarantine", "balanced"],
               [[r["table_id"], r["source"], r["entity"], r["landed"], r["bronze"], r["silver"], r["quarantine"],
                 _status(r["balanced"], "yes", "NO")] for r in rec["rows"]] + (
               [["total", "", "", rec["landed"], rec["bronze"], rec["silver"], rec["quarantine"],
                 _status(None if rec["silver"] is None else rec["landed"] == rec["bronze"] == rec["silver"] + rec["quarantine"],
                         "yes", "NO")]] if rec["rows"] else []), {3, 4, 5, 6}))
    g = d["gold"]
    if g:
        add(f"<h3>Gold</h3><p>Energy conservation: silver total {_fmt(g['silver_total'], 6)} "
            f"(on the grid {_fmt(g['silver_total_on_grid'], 6)}, {_fmt(g['silver_rows_outside_grid'])} rows outside the grid). "
            f"Period {escape(' to '.join(g['period'] or []))}; slots expected {_fmt(g['expected_slots'])} = present "
            f"{_fmt(g['present_slots'])} + missing {_fmt(g['missing_slots'])}.</p>")
        add(_table(["output", "total", "difference from silver", "conserved"], [
            [n, t, g["silver_total_on_grid"] - t, _status(abs(g["silver_total_on_grid"] - t) <= 1e-6)]
            for n, t in g["output_totals"].items()], {1, 2}))
        add("<h3>Gap report: missing intervals per reason</h3>" + _table(["reason", "intervals"], [
            [r, n] for r, n in sorted(g["gap_reasons"].items(), key=lambda kv: (-kv[1], kv[0]))] + (
            [["total", sum(g["gap_reasons"].values())]] if g["gap_reasons"] else []), {1}))
        for p in g["problems"]:
            add(f'<p class="bad">{escape(str(p))}</p>')
    else:
        add('<h3>Gold</h3><p class="mute">no Gold reconciliation for this run</p>')

    q = d["quarantine"]
    add("<h2>Quarantine</h2>" + _table(["reason code", "records"], [[c, n] for c, n in q["counts"].items()] + (
        [["total", sum(q["counts"].values())]] if q["counts"] else []), {1}))
    for code, examples in q["examples"].items():
        add(f"<h3>{escape(code)}</h3>")
        for e in examples:
            add(f'<p><code>{escape(e["record_ref"])}</code> <span class="mute">rules {escape(e["rules"])}</span></p>'
                f'<pre>{escape(e["raw"])}</pre>')

    dr = d.get("drift")
    add("<h2>Schema drift</h2>")
    if dr is None:
        add('<p class="mute">no drift analysis for this run</p>')
    else:
        add(f"<p>mode <b>{escape(dr['mode'])}</b> · previous approved run {escape(str(dr['previous_run'] or '-'))}"
            + (f" · spec version {dr['spec_version']} (parent {escape(str((dr['parent'] or {}).get('run_id')))} "
               f"v{(dr['parent'] or {}).get('version')})" if dr["spec_version"] else "") + "</p>")
        if dr["note"]:
            add(f'<p class="mute">{escape(dr["note"])}</p>')
        add("<h3>Findings</h3>" + _table(["table", "finding", "detail", "needs approval"], [
            [f["table"], f["type"], f["detail"], "yes" if f["approval"] else "no"] for f in dr["findings"]]))
        dec = dr["decisions"]
        if dec:
            add(f"<h3>Decisions</h3><p>{dec['inherited']} inherited unchanged from the previous spec (no re-approval); "
                f"new: {escape(', '.join(dec['new']) or 'none')}.</p>")
            add(_table(["decision", "summary", "status", "confidence", "by", "at"], [
                [c["id"], c["summary"], c["status"], c["tier"], c["by"], c["at"]] for c in dec["changed"]]))
            add("<h3>Spec diff</h3>" + _table(["table", "mapping changes", "columns added", "columns removed"], [
                [t["table_id"], "; ".join(f"{m['field']}: {m['from']} -> {m['to']}" for m in t["mappings_changed"]) or "-",
                 ", ".join(t["columns_added"]) or "-", ", ".join(t["columns_removed"]) or "-"]
                for t in dr.get("spec_diff", []) if t["mappings_changed"] or t["columns_added"] or t["columns_removed"]]))
        ev = dr["evolution"]
        add("<h3>Code evolution</h3>" + _table(["stage", "unit", "evolved from", "version", "heals", "lines changed", "tokens spent",
                                                "fresh generation (previous run)"], [
            [e["stage"], e["unit"], e["parent"], e["version"], e["heals"],
             "-" if not e["diff"] else f"+{e['diff']['added']} / -{e['diff']['removed']}", e["tokens"], e["fresh_estimate"]]
            for e in ev], {3, 4, 6, 7}))
        if ev:
            spent = sum(e["tokens"] or 0 for e in ev)
            fresh = sum(e["fresh_estimate"] or 0 for e in ev)
            add(f'<p class="mute">tokens spent on evolution {_fmt(spent)} vs {_fmt(fresh)} that generating the same code '
                "fresh cost in the previous run; code diffs are stored next to each version in the registry (code.diff)</p>")

    eq = d.get("equivalence")
    if eq:
        add("<h2>Equivalence with the previous run</h2>")
        add(f'<p>candidate {escape(eq["candidate"])} vs baseline {escape(eq["baseline"])}: '
            f'<b class="{"ok" if eq["verdict"] == "EQUIVALENT" else "bad"}">{escape(eq["verdict"])}</b> '
            f'({eq["difference_count"]} differences)</p>')
        add(_table(["layer", "entity", "baseline rows", "candidate rows", "differences"],
                   [[r["layer"], r["entity"], r["baseline_rows"], r["candidate_rows"], r["differences"]] for r in eq["rows"]], {2, 3, 4}))
        if eq["differences"]:
            add("<p>first differences:</p><pre>" + escape("\n".join(eq["differences"])) + "</pre>")
        add("<h3>Columns dropped from Silver on purpose</h3>" + _table(["decision", "what", "reason"], [
            [x["decision"], x["summary"], x["reason"]] for x in eq["dropped_columns"]]))
    add("<h2>Flags</h2>" + _table(["flag", "records"], [[f, n] for f, n in sorted(d["flags"].items())], {1}))

    dec = d["decisions"]
    add("<h2>Human decisions</h2>" + _table(["decision", "summary", "status", "by", "at", "comment"], [
        [r["decision_id"], r["summary"], r["status"], r["by"], r["at"], r["comment"]] for r in dec["log"]]))
    add("<h3>Auto-accepted decisions (confidence)</h3>" + _table(["decision", "kind", "summary", "confidence", "why"], [
        [a["id"], a["kind"], a["summary"], a["tier"], a["reason"]] for a in dec["auto_accepted"]]))

    add("<h2>Data quality: complete vs incomplete days</h2>")
    q_rows = [[n, v["days"], v["complete"], v["incomplete"]] for n, v in (g or {}).get("quality", {}).items()]
    add(_table(["output", "days", "complete", "incomplete"], q_rows, {1, 2, 3}))
    return ('<!DOCTYPE html><html lang="en"><head><meta charset="utf-8">'
            '<meta name="viewport" content="width=device-width,initial-scale=1">'
            f"<title>Run report {escape(d['run_id'])}</title><style>{CSS}</style></head><body>{''.join(out)}</body></html>")


def write_report(settings: Settings, ops: Any, run_id: str, mask: Mask) -> Path:
    path = _layer(settings, "report", run_id) / "report.html"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(render_html(collect(settings, ops, run_id, mask)), encoding="utf-8")
    return path
