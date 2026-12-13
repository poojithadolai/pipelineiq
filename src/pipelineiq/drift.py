"""Deterministic schema-drift detection between two deliveries of the same sources (no LLM, domain-neutral).

``detect_drift`` compares the profile of a new run with the profile of the previous APPROVED run, table by table
(tables are paired by logical identity, see ``table_identity``). Findings are typed: COLUMN_RENAMED_CANDIDATE (a removed
and an added column of the same inferred type with similar value patterns; the score is computed here, never by a
model), COLUMN_ADDED, COLUMN_REMOVED, TYPE_CHANGED, FORMAT_CHANGED, ROWCOUNT_CHANGED. A finding "touches the spec" when
the previous approved spec used the column; only those need a human.
"""

from __future__ import annotations

import difflib
import re
from collections.abc import Mapping
from typing import Any

from pipelineiq.profile_inventory import _type_hint
from pipelineiq.table_identity import match_tables

RENAMED, ADDED, REMOVED = "COLUMN_RENAMED_CANDIDATE", "COLUMN_ADDED", "COLUMN_REMOVED"
TYPE_CHANGED, FORMAT_CHANGED, ROWCOUNT_CHANGED = "TYPE_CHANGED", "FORMAT_CHANGED", "ROWCOUNT_CHANGED"
FINDING_TYPES = (RENAMED, ADDED, REMOVED, TYPE_CHANGED, FORMAT_CHANGED, ROWCOUNT_CHANGED)
RENAME_MIN_SCORE = 0.6  # a pair below this is two unrelated columns
STRONG_RENAME_SCORE = 0.85  # at or above: MEDIUM confidence, below: LOW
PATTERN_WEIGHT, NAME_WEIGHT = 0.8, 0.2
ROWCOUNT_TOLERANCE = 0.25  # relative change that is worth a note
NEEDS_APPROVAL = (RENAMED, REMOVED, TYPE_CHANGED, FORMAT_CHANGED)  # when the previous spec used the column


def _jaccard(a: set[Any], b: set[Any]) -> float:
    return len(a & b) / len(a | b) if a | b else 1.0


def _interval_overlap(a: tuple[float, float], b: tuple[float, float]) -> float:
    low, high = max(a[0], b[0]), min(a[1], b[1])
    span = max(a[1], b[1]) - min(a[0], b[0])
    return 1.0 if span == 0 else max(0.0, high - low) / span


def _name_key(name: str) -> str:
    return re.sub(r"[^a-z0-9]", "", name.lower())


def column_similarity(old: Mapping[str, Any], new: Mapping[str, Any], old_name: str = "", new_name: str = "") -> tuple[float, dict[str, float]]:
    """(score 0..1, components). Zero when the inferred types differ; otherwise the mean similarity of the value
    patterns the profile records (datetime formats, numeric range and decimals, padding, blanks, distinct count, top
    values), weighted 0.8, plus 0.2 for the similarity of the names."""
    if _type_hint(old) != _type_hint(new):
        return 0.0, {}
    parts: dict[str, float] = {}
    formats_old, formats_new = set(old.get("datetime_formats") or {}), set(new.get("datetime_formats") or {})
    if formats_old or formats_new:
        parts["formats"] = _jaccard(formats_old, formats_new)
    if all(k in s for s in (old, new) for k in ("numeric_min", "numeric_max")):
        parts["range"] = _interval_overlap((old["numeric_min"], old["numeric_max"]), (new["numeric_min"], new["numeric_max"]))
    if "max_decimal_places" in old and "max_decimal_places" in new:
        top = max(old["max_decimal_places"], new["max_decimal_places"], 1)
        parts["decimals"] = 1 - abs(old["max_decimal_places"] - new["max_decimal_places"]) / top
    for key in ("padded_share", "blank_share"):
        if key in old and key in new:
            parts[key] = 1 - min(1.0, abs(old[key] - new[key]))
    if old.get("distinct_count") and new.get("distinct_count"):
        parts["distinct"] = min(old["distinct_count"], new["distinct_count"]) / max(old["distinct_count"], new["distinct_count"])
    tops_old = {str(v["value"]) for v in old.get("top_values") or []}
    tops_new = {str(v["value"]) for v in new.get("top_values") or []}
    if tops_old and tops_new and not old.get("sensitive") and not new.get("sensitive"):
        parts["top_values"] = _jaccard(tops_old, tops_new)
    pattern = sum(parts.values()) / len(parts) if parts else 0.0
    name = difflib.SequenceMatcher(None, _name_key(old_name), _name_key(new_name)).ratio() if old_name or new_name else 0.0
    parts["name"] = name
    return round(PATTERN_WEIGHT * pattern + NAME_WEIGHT * name, 3), {k: round(v, 3) for k, v in parts.items()}


def _tables(profile: Mapping[str, Any]) -> dict[tuple[str, str], Mapping[str, Any]]:
    return {(f["file_name"], t): data for f in profile["files"] for t, data in f["tables"].items()}


def _rename_pairs(old_cols: Mapping[str, Mapping[str, Any]], new_cols: Mapping[str, Mapping[str, Any]],
                  removed: list[str], added: list[str]) -> list[tuple[str, str, float, dict[str, float]]]:
    """Greedy one-to-one pairing of removed and added columns by descending score."""
    scored = []
    for r in removed:
        for a in added:
            score, parts = column_similarity(old_cols[r], new_cols[a], r, a)
            if score >= RENAME_MIN_SCORE:
                scored.append((score, r, a, parts))
    pairs, used_old, used_new = [], set(), set()
    for score, r, a, parts in sorted(scored, key=lambda x: (-x[0], x[1], x[2])):
        if r not in used_old and a not in used_new:
            pairs.append((r, a, score, parts))
            used_old.add(r)
            used_new.add(a)
    return pairs


def detect_table(old: Mapping[str, Any], new: Mapping[str, Any], used: set[str]) -> list[dict[str, Any]]:
    """Findings of one paired table. ``used`` = names of the previous table's columns the previous spec relied on."""
    oc, nc = old["columns"], new["columns"]
    removed = [c for c in oc if c not in nc]
    added = [c for c in nc if c not in oc]
    findings: list[dict[str, Any]] = []
    renames = _rename_pairs(oc, nc, removed, added)
    for r, a, score, parts in renames:
        findings.append({"type": RENAMED, "from": r, "to": a, "score": score, "type_hint": _type_hint(nc[a]),
                         "evidence": parts, "touches_spec": r in used})
    renamed_old, renamed_new = {r for r, *_ in renames}, {a for _, a, *_ in renames}
    findings += [{"type": REMOVED, "column": c, "touches_spec": c in used} for c in removed if c not in renamed_old]
    findings += [{"type": ADDED, "column": c, "type_hint": _type_hint(nc[c]), "touches_spec": False}
                 for c in added if c not in renamed_new]
    pairs = [(c, c) for c in oc if c in nc] + [(r, a) for r, a, *_ in renames]
    for o, n in pairs:
        before, after = _type_hint(oc[o]), _type_hint(nc[n])
        if before != after:
            findings.append({"type": TYPE_CHANGED, "column": n, "previous_column": o, "from": before, "to": after,
                             "touches_spec": o in used})
        fo, fn = sorted(oc[o].get("datetime_formats") or {}), sorted(nc[n].get("datetime_formats") or {})
        if before == after and fo != fn and (fo or fn):
            findings.append({"type": FORMAT_CHANGED, "column": n, "previous_column": o, "from": fo, "to": fn,
                             "touches_spec": o in used})
    rows_old, rows_new = old.get("row_count", 0), new.get("row_count", 0)
    if rows_old and abs(rows_new - rows_old) / rows_old > ROWCOUNT_TOLERANCE or (not rows_old and rows_new):
        findings.append({"type": ROWCOUNT_CHANGED, "from": rows_old, "to": rows_new,
                         "change": round((rows_new - rows_old) / rows_old, 3) if rows_old else None, "touches_spec": False})
    return findings


def requires_approval(finding: Mapping[str, Any]) -> bool:
    return finding["type"] in NEEDS_APPROVAL and bool(finding["touches_spec"])


def detect_drift(previous: Mapping[str, Any], current: Mapping[str, Any],
                 used: Mapping[tuple[str, str], set[str]]) -> dict[str, Any]:
    """Compare two profiles. ``used`` maps a previous (file, table) to the column names the previous spec used.

    ``mode`` is ``inherit`` when every table pairs one-to-one (the spec can be inherited and only the findings need a
    decision) and ``full_planning_required`` when a table appeared, vanished or is ambiguous."""
    old_tables, new_tables = _tables(previous), _tables(current)
    matched = match_tables(old_tables, new_tables)
    tables = []
    for logical, (old_key, new_key) in sorted(matched["pairs"].items()):
        findings = detect_table(old_tables[old_key], new_tables[new_key], used.get(old_key, set()))
        for f in findings:
            f["requires_approval"] = requires_approval(f)
        tables.append({"logical_id": logical, "previous": {"source_file": old_key[0], "table": old_key[1]},
                       "current": {"source_file": new_key[0], "table": new_key[1]}, "findings": findings,
                       "needs_approval": any(f["requires_approval"] for f in findings)})
    problems = [f"table {k} of the previous delivery has no counterpart" for k in matched["only_previous"]] + \
               [f"table {k} is new or ambiguous" for k in matched["only_current"]]
    counts: dict[str, int] = {t: 0 for t in FINDING_TYPES}
    for t in tables:
        for f in t["findings"]:
            counts[f["type"]] += 1
    return {"mode": "inherit" if not problems else "full_planning_required", "problems": problems, "tables": tables,
            "totals": {"findings": sum(counts.values()), "by_type": {k: v for k, v in counts.items() if v},
                       "tables_needing_approval": sum(1 for t in tables if t["needs_approval"])}}


def used_columns(spec_doc: Mapping[str, Any]) -> dict[tuple[str, str], set[str]]:
    """Columns of the previous approved spec that something relies on: mappings, transformations (including unit and
    canonical columns) and rule bindings (resolved names ``file/table.column`` in the document)."""
    used: dict[tuple[str, str], set[str]] = {}
    for s in spec_doc["sources"]:
        names = used.setdefault((s["source_file"], s["table"]), set())
        for m in s["mappings"]:
            names.add(m["column"])
        for t in s["transformations"]:
            names.update(n for n in (t.get("column"), t.get("unit_source_column"), t.get("canonical_column")) if n)
    for b in spec_doc["rule_bindings"]:
        for labels in (b.get("column_names") or {}).values():
            for label in labels:
                path, _, column = label.rpartition(".")
                file_name, _, table = path.partition("/")
                used.setdefault((file_name, table), set()).add(column)
    return used
