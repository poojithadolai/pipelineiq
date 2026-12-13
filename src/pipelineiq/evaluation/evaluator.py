"""Evaluator: the ONLY module that reads a dataset's answer key (``<dataset_dir>/ground_truth/``).

A measuring instrument, never an input to generation: nothing in the planner, profiler, rule pack loader, code
generation or any prompt builder imports this package, and its output (``data/lake/eval/``) is read by no agent.
Comparison is at record level (by record_ref) between the run's Silver + quarantine outputs and the key:
classification (silver vs quarantine, primary reason code), flags, canonical values and timestamps, masked text,
row counts per layer; and, when the run has Gold, the daily values and charges (rolled up to the key's grain) and the
gap report per missing interval, each mismatch shown with the inputs that produced it. Dataset-specific names live in ``config/evaluation/<dataset>.yaml``.
"""

from __future__ import annotations

import csv
import json
import math
from collections import Counter, defaultdict
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import yaml

from pipelineiq.settings import Settings

ANSWER_KEY_DIR = "ground_truth"
CONFIG_DIR = Path("config") / "evaluation"
MAX_EXAMPLES = 20
SILVER, QUARANTINE, MISSING = "SILVER", "QUARANTINE", "MISSING"
LINEAGE = ("record_ref", "source_file", "locator", "load_ts", "run_id")


@dataclass
class AnswerKey:
    outcomes: list[dict[str, str]]
    pii: list[dict[str, str]]
    gaps: list[dict[str, str]]
    manifest: dict[str, Any]
    gold: list[dict[str, str]] = field(default_factory=list)


@dataclass
class RunOutputs:
    silver: dict[str, tuple[str, dict[str, Any]]]  # record_ref -> (entity, silver row)
    quarantine: dict[str, tuple[str, dict[str, Any]]]  # record_ref -> (entity, quarantine row)
    bronze_raw: dict[str, dict[str, Any]] = field(default_factory=dict)  # record_ref -> raw Bronze values
    gold: dict[str, list[dict[str, Any]]] = field(default_factory=dict)  # gold output name -> rows


def load_config(path: Path) -> dict[str, Any]:
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def find_config(project_root: Path, rule_pack: str) -> Path:
    """The evaluation config of the dataset that belongs to ``rule_pack`` (exactly one must exist)."""
    found = [p for p in sorted((project_root / CONFIG_DIR).glob("*.yaml")) if load_config(p).get("rule_pack") == rule_pack]
    if len(found) != 1:
        raise FileNotFoundError(f"expected one evaluation config for rule pack {rule_pack!r} in {CONFIG_DIR}, found {len(found)}")
    return found[0]


def _csv(path: Path) -> list[dict[str, str]]:
    if not path.is_file():
        return []
    with path.open(encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh))


def load_answer_key(project_root: Path, cfg: Mapping[str, Any]) -> AnswerKey:
    base = project_root / cfg["dataset_dir"]
    key = base / ANSWER_KEY_DIR
    if not (key / cfg["outcomes"]).is_file():
        raise FileNotFoundError(f"answer key not found: {key / cfg['outcomes']}")
    manifest_path = base / cfg.get("manifest", "")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8")) if cfg.get("manifest") and manifest_path.is_file() else {}
    gold_file = (cfg.get("gold") or {}).get("file")
    return AnswerKey(_csv(key / cfg["outcomes"]), _csv(key / cfg["pii"]) if cfg.get("pii") else [],
                     _csv(key / cfg["gaps"]) if cfg.get("gaps") else [], manifest,
                     _csv(key / gold_file) if gold_file else [])


def load_run_outputs(storage_root: Path, run_id: str) -> RunOutputs:
    silver: dict[str, tuple[str, dict[str, Any]]] = {}
    quarantine: dict[str, tuple[str, dict[str, Any]]] = {}
    for layer, target in (("silver", silver), ("quarantine", quarantine)):
        folder = storage_root / layer / f"run_id={run_id}"
        if not folder.is_dir():
            raise FileNotFoundError(f"run {run_id} has no {layer} output ({folder}); run run_silver.py first")
        for path in sorted(folder.glob("*.parquet")):
            for row in pq.read_table(path).to_pylist():
                target[row["record_ref"]] = (path.stem, row)
    raw: dict[str, dict[str, Any]] = {}
    for path in sorted((storage_root / "bronze" / f"run_id={run_id}").glob("*.parquet")):
        for row in pq.read_table(path).to_pylist():
            raw[row["record_ref"]] = {k: v for k, v in row.items() if k not in LINEAGE}
    gold = {path.stem: pq.read_table(path).to_pylist()
            for path in sorted((storage_root / "gold" / f"run_id={run_id}").glob("*.parquet"))}
    return RunOutputs(silver, quarantine, raw, gold)


def _float(text: str | None) -> float | None:
    try:
        return float(text) if text not in (None, "") else None
    except ValueError:
        return None


def _timestamp(text: str | None) -> datetime | None:
    if not text:
        return None
    value = datetime.fromisoformat(text)
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def _ratio(a: int, b: int) -> float | None:
    return round(a / b, 6) if b else None


def _flags_of(text: str) -> set[str]:
    return {f.strip() for f in (text or "").replace(";", ",").split(",") if f.strip()}


def evaluate(cfg: Mapping[str, Any], key: AnswerKey, out: RunOutputs, run_id: str) -> dict[str, Any]:
    col = cfg["outcome_columns"]
    status_of = {v: k.upper() for k, v in cfg["status_values"].items()}
    entities = cfg["entities"]
    tol = float(cfg.get("value_abs_tolerance", 1e-9))

    confusion: Counter[tuple[str, str]] = Counter()
    status_ok = label_ok = 0
    class_examples: dict[str, list[dict[str, Any]]] = defaultdict(list)
    mismatch_counts: Counter[str] = Counter()
    flag_stats: dict[str, Counter[str]] = defaultdict(Counter)
    flag_examples: dict[str, list[dict[str, Any]]] = defaultdict(list)
    values = {"value": Counter(), "timestamp": Counter()}
    value_examples: dict[str, list[dict[str, Any]]] = defaultdict(list)
    by_file: dict[str, Counter[str]] = defaultdict(Counter)
    keyed = set()

    def detail(ref: str, expected: dict[str, Any], actual: dict[str, Any]) -> dict[str, Any]:
        return {"record_ref": ref, "expected": expected, "actual": actual, "bronze_raw": out.bronze_raw.get(ref)}

    for rec in key.outcomes:
        ref = rec[col["record_ref"]]
        keyed.add(ref)
        source_file = ref.split("|", 1)[0]
        exp_status = status_of.get(rec[col["status"]], rec[col["status"]])
        exp_label = rec[col["reason_code"]] if exp_status == QUARANTINE else SILVER
        if ref in out.silver:
            act_status, act_label = SILVER, SILVER
            entity, row = out.silver[ref]
            act_flags = set(row.get("flags") or [])
        elif ref in out.quarantine:
            entity, row = out.quarantine[ref]
            act_status, act_label, act_flags = QUARANTINE, row["reason_code"], set()
        else:
            entity, row, act_status, act_label, act_flags = None, {}, MISSING, MISSING, set()
        by_file[source_file].update({f"expected_{exp_status.lower()}": 1, f"actual_{act_status.lower()}": 1})
        confusion[(exp_label, act_label)] += 1
        status_ok += exp_status == act_status
        label_ok += exp_label == act_label
        expected = {"entity": rec.get(col["entity"]), "status": exp_status, "reason_code": rec[col["reason_code"]] or None,
                    "flags": sorted(_flags_of(rec.get(col["flag"], "")))}
        actual = {"entity": entity, "status": act_status, "reason_code": row.get("reason_code"),
                  "rule_ids": row.get("rule_ids"), "flags": sorted(act_flags)}
        if exp_label != act_label:
            kind = f"{exp_label} -> {act_label}"
            mismatch_counts[kind] += 1
            if len(class_examples[kind]) < MAX_EXAMPLES:
                class_examples[kind].append(detail(ref, expected, actual))
        exp_flags = _flags_of(rec.get(col["flag"], ""))
        for flag in exp_flags | act_flags:
            hit = "tp" if flag in exp_flags and flag in act_flags else ("fn" if flag in exp_flags else "fp")
            flag_stats[flag][hit] += 1
            if hit != "tp" and len(flag_examples[f"{flag} {hit}"]) < MAX_EXAMPLES:
                flag_examples[f"{flag} {hit}"].append(detail(ref, expected, actual))
        # canonical values of records both sides keep in silver
        spec = entities.get(rec.get(col["entity"]), {})
        if exp_status == SILVER and act_status == SILVER:
            for kind, key_col, field_name, parse in (("value", col.get("value"), spec.get("value_field"), _float),
                                                     ("timestamp", col.get("timestamp"), spec.get("timestamp_field"),
                                                      _timestamp)):
                if not key_col or not field_name or not rec.get(key_col):
                    continue
                want, got = parse(rec[key_col]), row.get(field_name)
                if isinstance(got, datetime):
                    got = got.astimezone(UTC)
                ok = (want is not None and got is not None and math.isclose(want, got, abs_tol=tol)) \
                    if kind == "value" else want == got
                values[kind]["compared"] += 1
                values[kind]["match"] += bool(ok)
                if not ok and len(value_examples[kind]) < MAX_EXAMPLES:
                    value_examples[kind].append(detail(ref, {**expected, field_name: str(want)}, {**actual, field_name: str(got)}))

    labels = sorted({e for e, _ in confusion} | {a for _, a in confusion})
    per_code = {}
    for label in labels:
        tp = confusion[(label, label)]
        predicted = sum(n for (_, a), n in confusion.items() if a == label)
        expected_n = sum(n for (e, _), n in confusion.items() if e == label)
        per_code[label] = {"expected": expected_n, "actual": predicted, "tp": tp,
                           "precision": _ratio(tp, predicted), "recall": _ratio(tp, expected_n)}
    unexpected = sorted((set(out.silver) | set(out.quarantine)) - keyed)
    total = len(key.outcomes)

    pii = _pii_check(cfg, key, out)
    gaps = _gap_check(cfg, key, out)
    gold = _gold_check(cfg, key, out)
    manifest = key.manifest
    actual_reason = Counter(r["reason_code"] for _, r in out.quarantine.values())
    actual_flags = Counter(f for _, r in out.silver.values() for f in r.get("flags") or [])
    return {
        "run_id": run_id, "dataset": cfg["dataset"],
        "evaluated_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "headline": {
            "records": total, "status_accuracy": _ratio(status_ok, total), "label_accuracy": _ratio(label_ok, total),
            "classification_mismatches": total - label_ok, "records_missing_from_output": confusion_total(confusion, MISSING),
            "unexpected_output_records": len(unexpected),
            "value_match_rate": _ratio(values["value"]["match"], values["value"]["compared"]),
            "timestamp_match_rate": _ratio(values["timestamp"]["match"], values["timestamp"]["compared"]),
            "pii_spans_leaked": pii["leaked"],
            "gold_value_match_rate": (gold.get("metrics") or {}).get("value_match_rate"),
            "gold_charge_match_rate": (gold.get("metrics") or {}).get("charge_match_rate"),
            "gap_reason_accuracy": gaps.get("reason_accuracy"),
        },
        "row_counts": {
            "landed_expected": (manifest.get("reconciliation") or {}).get("landed"),
            "bronze_actual": len(out.bronze_raw),
            "silver": {"expected": sum(1 for r in key.outcomes if status_of.get(r[col["status"]]) == SILVER),
                       "actual": len(out.silver)},
            "quarantine": {"expected": sum(1 for r in key.outcomes if status_of.get(r[col["status"]]) == QUARANTINE),
                           "actual": len(out.quarantine)},
            "by_source_file": {f: dict(c) for f, c in sorted(by_file.items())},
        },
        "reason_codes": {"per_code": per_code,
                         "counts": {c: {"expected": (manifest.get("expected_by_reason") or {}).get(c),
                                        "actual": actual_reason.get(c, 0)}
                                    for c in sorted(set(actual_reason) | set(manifest.get("expected_by_reason") or {}))}},
        "confusion": [{"expected": e, "actual": a, "count": n} for (e, a), n in sorted(confusion.items())],
        "classification_mismatches": {"counts": dict(mismatch_counts), "examples": dict(class_examples)},
        "flags": {"per_flag": {f: {"expected": s["tp"] + s["fn"], "actual": s["tp"] + s["fp"], **dict(s),
                                   "precision": _ratio(s["tp"], s["tp"] + s["fp"]),
                                   "recall": _ratio(s["tp"], s["tp"] + s["fn"])}
                               for f, s in sorted(flag_stats.items())},
                  "actual_counts": dict(sorted(actual_flags.items())), "examples": dict(flag_examples)},
        "values": {k: dict(v) for k, v in values.items()} | {"examples": dict(value_examples)},
        "pii": pii,
        "gaps": gaps,
        "gold": gold,
        "unexpected_output_records": unexpected[:MAX_EXAMPLES],
    }


def confusion_total(confusion: Counter[tuple[str, str]], actual: str) -> int:
    return sum(n for (_, a), n in confusion.items() if a == actual)


def _pii_check(cfg: Mapping[str, Any], key: AnswerKey, out: RunOutputs) -> dict[str, Any]:
    """Every personal-data span of the key must be absent from the record's silver row and quarantine raw values."""
    c = cfg.get("pii_columns") or {}
    leaked: list[dict[str, Any]] = []
    checked = 0
    for span in key.pii:
        ref = f"{span[c.get('source_file', 'source_file')]}|{span[c.get('locator', 'locator')]}"
        text = span[c.get("text", "text")]
        row = (out.silver.get(ref) or out.quarantine.get(ref) or (None, None))[1]
        if row is None or not text:
            continue
        checked += 1
        if any(isinstance(v, str) and text in v for v in row.values()):
            leaked.append({"record_ref": ref, "column": span.get(c.get("column", "field")),
                           "entity_type": span.get(c.get("entity_type", "entity_type"))})
    return {"spans": len(key.pii), "checked": checked, "leaked": len(leaked), "leak_examples": leaked[:MAX_EXAMPLES]}


NOT_A_GAP, NOT_IN_KEY = "NOT_A_GAP", "NOT_IN_KEY"
SILVER_NOISE = (*LINEAGE, "source_table", "flags")


def _utc(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
    return _timestamp(value) if isinstance(value, str) else None


def _day(value: Any) -> str:
    return str(value)[:10]


def _plain(row: Mapping[str, Any]) -> dict[str, Any]:
    return {k: (v.isoformat() if isinstance(v, datetime) else v) for k, v in row.items() if k not in SILVER_NOISE}


def _silver_rows(out: RunOutputs, entity: str | None) -> list[dict[str, Any]]:
    return [row for e, row in out.silver.values() if e == entity] if entity else []


def _measure_index(cfg: Mapping[str, Any], out: RunOutputs) -> dict[tuple[str, str], dict[str, Any]]:
    """(key, UTC day) -> silver interval count and value sum: the inputs Gold summed."""
    m = (cfg.get("gold") or {}).get("measure") or {}
    index: dict[tuple[str, str], dict[str, Any]] = defaultdict(lambda: {"silver_intervals": 0, "silver_sum": 0.0})
    for row in _silver_rows(out, m.get("entity")):
        at = _utc(row.get(m["timestamp"]))
        if at is None:
            continue
        cell = index[(str(row[m["key"]]), at.date().isoformat())]
        cell["silver_intervals"] += 1
        cell["silver_sum"] += float(row.get(m["value"]) or 0.0)
    return index


def _reason_mapper(cfg: Mapping[str, Any]):
    mapping = cfg.get("gap_reason_map") or {}

    def mapped(reason: str) -> str:
        cls, _, code = reason.partition(":")
        return str(mapping[cls]).replace("{code}", code) if cls in mapping else reason
    return mapped


def _gap_check(cfg: Mapping[str, Any], key: AnswerKey, out: RunOutputs) -> dict[str, Any]:
    """Per missing interval: is it a gap on both sides, and does our reason map to the key's cause?"""
    c = cfg.get("gap_columns") or {}
    cause_col = c.get("cause", "cause")
    result: dict[str, Any] = {"expected_total": len(key.gaps),
                              "expected_by_cause": dict(Counter(g.get(cause_col, "") for g in key.gaps))}
    g = cfg.get("gold") or {}
    rows = out.gold.get((g.get("outputs") or {}).get("gaps", ""))
    if rows is None or not c.get("key") or not c.get("timestamp"):
        return result | {"actual": None, "reason_accuracy": None, "note": "the run has no gap report (run run_gold.py)"}
    ours = g["ours"]
    mapped = _reason_mapper(cfg)
    expected = {(str(r[c["key"]]), _timestamp(r[c["timestamp"]])): r[cause_col] for r in key.gaps}
    actual = {(str(r[ours["key"]]), _utc(r[ours["gap_timestamp"]])): str(r[ours["reason"]]) for r in rows}
    measure = _measure_index(cfg, out)
    gap_reasons_on: dict[tuple[str, str], Counter[str]] = defaultdict(Counter)
    for (k, at), reason in actual.items():
        gap_reasons_on[(k, at.date().isoformat())][reason] += 1
    ev = g.get("events") or {}
    events = _silver_rows(out, ev.get("entity"))

    def inputs(k: str, at: datetime, cause: str) -> dict[str, Any]:
        day = at.date().isoformat()
        quarantined = [{"record_ref": ref, "reason_code": row.get("reason_code"), "raw_values": row.get("raw_values")}
                       for ref, (_, row) in sorted(out.quarantine.items()) if k in str(row.get("raw_values") or "")]
        quarantined.sort(key=lambda q: q["reason_code"] != cause)
        return {"silver_that_day": measure.get((k, day)), "our_gap_reasons_that_day": dict(gap_reasons_on.get((k, day), {})),
                "quarantined_records_of_key": quarantined[:5], "quarantined_records_of_key_total": len(quarantined),
                "events_that_day": [_plain(e) for e in events if str(e.get(ev.get("key"))) == k
                                    and (_utc(e.get(ev.get("timestamp"))) or at).date().isoformat() == day][:10]}

    cross: Counter[tuple[str, str]] = Counter()
    kinds: Counter[str] = Counter()
    examples: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for slot in sorted(set(expected) | set(actual), key=lambda s: (s[0], s[1] or datetime.min.replace(tzinfo=UTC))):
        want = expected.get(slot, NOT_IN_KEY)
        got = actual.get(slot)
        got_mapped = mapped(got) if got is not None else NOT_A_GAP
        cross[(want, got or NOT_A_GAP)] += 1
        if want != got_mapped:
            kind = f"{want} -> {got_mapped}"
            kinds[kind] += 1
            if len(examples[kind]) < MAX_EXAMPLES and slot[1] is not None:
                examples[kind].append({"id": f"{slot[0]} {slot[1].isoformat()}", "expected": {"cause": want},
                                       "actual": {"reason": got}, "inputs": inputs(slot[0], slot[1], want)})
    both = set(expected) & set(actual)
    reason_ok = sum(expected[s] == mapped(actual[s]) for s in both)
    causes = sorted(set(expected.values()) | {mapped(r) for r in actual.values()})
    per_cause = {}
    for cause in causes:
        tp = sum(1 for s in both if expected[s] == cause and mapped(actual[s]) == cause)
        exp_n = sum(1 for v in expected.values() if v == cause)
        act_n = sum(1 for v in actual.values() if mapped(v) == cause)
        per_cause[cause] = {"expected": exp_n, "actual": act_n, "tp": tp,
                            "precision": _ratio(tp, act_n), "recall": _ratio(tp, exp_n)}
    return result | {
        "actual": len(actual), "actual_by_reason": dict(sorted(Counter(actual.values()).items())),
        "slots_in_both": len(both), "only_in_key": len(set(expected) - set(actual)),
        "only_in_ours": len(set(actual) - set(expected)),
        "slot_precision": _ratio(len(both), len(actual)), "slot_recall": _ratio(len(both), len(expected)),
        "reason_accuracy": _ratio(reason_ok, len(both)), "per_cause": per_cause,
        "cross_tab": [{"expected": e, "actual": a, "count": n} for (e, a), n in sorted(cross.items())],
        "mismatch_counts": dict(kinds), "examples": dict(examples)}


def _gold_check(cfg: Mapping[str, Any], key: AnswerKey, out: RunOutputs) -> dict[str, Any]:
    """Daily value and charge per key row, our rows rolled up to the key's grain, each mismatch with its inputs."""
    g = cfg.get("gold")
    if not g:
        return {"note": "no gold section in the evaluation config"}
    outs, ours, kc = g["outputs"], g["ours"], g["key_columns"]
    measure_rows, charge_rows = out.gold.get(outs.get("measure", "")), out.gold.get(outs.get("charge", ""))
    if measure_rows is None and charge_rows is None:
        return {"expected_rows": len(key.gold), "note": "the run has no gold output (run run_gold.py)"}
    gb = g["group_by"]
    group_of = {str(r[gb["key"]]): str(r[gb["group"]]) for r in _silver_rows(out, gb["entity"])}
    rolled: dict[tuple[str, str], dict[str, Any]] = {}

    def cell(row: Mapping[str, Any]) -> dict[str, Any]:
        k = str(row[ours["key"]])
        at = (group_of.get(k, k), _day(row[ours["day"]]))
        return rolled.setdefault(at, {"keys": [], "value": 0.0, "expected": 0, "present": 0, "charge": 0.0,
                                      "labels": set(), "rows": []})
    for row in measure_rows or []:
        c = cell(row)
        c["keys"].append(str(row[ours["key"]]))
        c["value"] += float(row[ours["value"]] or 0.0)
        c["expected"] += int(row[ours["expected"]])
        c["present"] += int(row[ours["present"]])
    for row in charge_rows or []:
        c = cell(row)
        c["charge"] += float(row[ours["charge"]] or 0.0)
        c["labels"].update(row.get(ours["labels"]) or [])
        c["rows"].append(_plain(row))
    measure = _measure_index(cfg, out)
    gaps_rows = out.gold.get(outs.get("gaps", "")) or []
    gap_reasons: dict[tuple[str, str], Counter[str]] = defaultdict(Counter)
    for row in gaps_rows:
        at = _utc(row[ours["gap_timestamp"]])
        gap_reasons[(str(row[ours["key"]]), at.date().isoformat() if at else "")][str(row[ours["reason"]])] += 1
    assign, rates = g.get("assignments") or {}, g.get("rates") or {}
    assignment_rows = _silver_rows(out, assign.get("entity"))
    rate_rows = _silver_rows(out, rates.get("entity"))
    vtol, mtol = float(g.get("value_tolerance", 1e-6)), float(g.get("money_tolerance", 0.005))

    def inputs(group: str, day: str, c: Mapping[str, Any] | None) -> dict[str, Any]:
        keys = sorted({k for k, grp in group_of.items() if grp == group} | set((c or {}).get("keys", [])))
        mine = [_plain(a) for a in assignment_rows if str(a.get(assign.get("group"))) == group]
        labels = {str(a.get(assign.get("label"))) for a in mine}
        return {"keys": {k: {**(measure.get((k, day)) or {"silver_intervals": 0, "silver_sum": 0.0}),
                             "our_gap_reasons": dict(gap_reasons.get((k, day), {}))} for k in keys},
                "our_charge_rows": (c or {}).get("rows", []), "assignments": mine,
                "rates": [_plain(r) for r in rate_rows if str(r.get(rates.get("label"))) in labels]}

    stats: Counter[str] = Counter()
    max_diff = {"value": 0.0, "charge": 0.0}
    kinds: Counter[str] = Counter()
    examples: dict[str, list[dict[str, Any]]] = defaultdict(list)
    seen = set()
    for rec in key.gold:
        group, day = str(rec[kc["group"]]), _day(rec[kc["day"]])
        seen.add((group, day))
        c = rolled.get((group, day))
        expected = {k: rec.get(v) for k, v in kc.items()}
        problems = []
        if c is None:
            problems.append("missing")
            actual: dict[str, Any] = {}
        else:
            actual = {"keys": c["keys"], "value": c["value"], "charge": c["charge"], "expected": c["expected"],
                      "present": c["present"], "labels": sorted(c["labels"])}
            stats["compared"] += 1
            for name, tol in (("value", vtol), ("charge", mtol)):
                want = _float(rec.get(kc.get(name, "")))
                if want is None:
                    continue
                diff = abs(want - c[name])
                max_diff[name] = max(max_diff[name], diff)
                stats[f"{name}_compared"] += 1
                stats[f"{name}_match"] += diff <= tol
                if diff > tol:
                    problems.append(name)
            counts_ok = all(_float(rec.get(kc.get(n, ""))) in (None, float(c[n])) for n in ("expected", "present"))
            stats["counts_match"] += counts_ok
            if not counts_ok:
                problems.append("counts")
            if kc.get("label") and rec.get(kc["label"]):
                stats["label_compared"] += 1
                label_ok = rec[kc["label"]] in c["labels"]
                stats["label_match"] += label_ok
                if not label_ok:
                    problems.append("label")
        for kind in problems:
            kinds[kind] += 1
            if len(examples[kind]) < MAX_EXAMPLES:
                examples[kind].append({"id": f"{group} {day}", "expected": expected, "actual": actual,
                                       "inputs": inputs(group, day, c)})
    n = stats["compared"]
    return {
        "expected_rows": len(key.gold), "rolled_up_rows": len(rolled), "compared": n,
        "rows_not_in_key": len(set(rolled) - seen),
        "metrics": {"value_match": stats["value_match"], "value_compared": stats["value_compared"],
                    "value_match_rate": _ratio(stats["value_match"], stats["value_compared"]),
                    "value_max_abs_diff": round(max_diff["value"], 9),
                    "charge_match": stats["charge_match"], "charge_compared": stats["charge_compared"],
                    "charge_match_rate": _ratio(stats["charge_match"], stats["charge_compared"]),
                    "charge_max_abs_diff": round(max_diff["charge"], 9),
                    "counts_match": stats["counts_match"], "label_match": stats["label_match"],
                    "label_compared": stats["label_compared"], "value_tolerance": vtol, "money_tolerance": mtol},
        "mismatch_counts": dict(kinds), "examples": dict(examples)}


def _fmt(value: Any) -> str:
    return "-" if value is None else (f"{value:.4f}" if isinstance(value, float) else str(value))


def render_markdown(result: Mapping[str, Any]) -> str:
    h = result["headline"]
    rc = result["row_counts"]
    lines = [f"# Evaluation of run {result['run_id']} against {result['dataset']}", "",
             "Local report. The answer key is read only by the evaluator; nothing here is ever given to an agent.", "",
             "## Headline", "",
             f"- records: {h['records']}; status accuracy (silver vs quarantine): {_fmt(h['status_accuracy'])}; "
             f"label accuracy (status + primary reason): {_fmt(h['label_accuracy'])}; mismatches: {h['classification_mismatches']}",
             f"- silver expected {rc['silver']['expected']} / actual {rc['silver']['actual']}; quarantine expected "
             f"{rc['quarantine']['expected']} / actual {rc['quarantine']['actual']}; bronze records {rc['bronze_actual']} "
             f"(landed expected {rc['landed_expected']})",
             f"- value match rate: {_fmt(h['value_match_rate'])}; timestamp match rate: {_fmt(h['timestamp_match_rate'])}; "
             f"PII spans leaked: {h['pii_spans_leaked']}; missing from output: {h['records_missing_from_output']}; "
             f"unexpected output records: {h['unexpected_output_records']}",
             f"- gold value match rate: {_fmt(h['gold_value_match_rate'])}; gold charge match rate: "
             f"{_fmt(h['gold_charge_match_rate'])}; gap reason accuracy: {_fmt(h['gap_reason_accuracy'])}", "",
             "## Reason codes (primary reason; SILVER = kept)", "",
             "| label | expected | actual | tp | precision | recall |", "|---|---|---|---|---|---|"]
    for label, s in result["reason_codes"]["per_code"].items():
        lines.append(f"| {label} | {s['expected']} | {s['actual']} | {s['tp']} | {_fmt(s['precision'])} | {_fmt(s['recall'])} |")
    lines += ["", "## Flags", "", "| flag | expected | actual | tp | fp | fn | precision | recall |", "|---|---|---|---|---|---|---|---|"]
    for flag, s in result["flags"]["per_flag"].items():
        lines.append(f"| {flag} | {s['expected']} | {s['actual']} | {s.get('tp', 0)} | {s.get('fp', 0)} | {s.get('fn', 0)} "
                     f"| {_fmt(s['precision'])} | {_fmt(s['recall'])} |")
    lines += ["", "## Confusion (expected -> actual, mismatches only)", ""]
    lines += [f"- {c['expected']} -> {c['actual']}: {c['count']}" for c in result["confusion"]
              if c["expected"] != c["actual"]] or ["- none"]

    def section(title: str, groups: Mapping[str, list[dict[str, Any]]], counts: Mapping[str, int] | None = None) -> None:
        lines.extend(["", f"## {title}", ""])
        if not groups:
            lines.append("- none")
        for kind, examples in groups.items():
            total = (counts or {}).get(kind, len(examples))
            lines.append(f"### {kind} ({total}{', first ' + str(len(examples)) + ' shown' if total > len(examples) else ''})")
            for ex in examples:
                lines.append(f"- `{ex['record_ref']}` expected {json.dumps(ex['expected'], default=str)} | actual "
                             f"{json.dumps(ex['actual'], default=str)}")
                lines.append(f"  - bronze raw: {json.dumps(ex['bronze_raw'], ensure_ascii=False, default=str)}")

    section("Classification mismatches", result["classification_mismatches"]["examples"],
            result["classification_mismatches"]["counts"])
    flag_counts = {f"{f} {hit}": s.get(hit, 0) for f, s in result["flags"]["per_flag"].items() for hit in ("fp", "fn")}
    section("Flag mismatches (fp = flagged but not expected, fn = expected but missing)", result["flags"]["examples"],
            flag_counts)
    section("Value mismatches", result["values"]["examples"])
    def with_inputs(title: str, block: Mapping[str, Any]) -> None:
        lines.extend(["", f"### {title}", ""])
        groups, counts = block.get("examples") or {}, block.get("mismatch_counts") or {}
        if not groups:
            lines.append("- none")
        for kind, examples in groups.items():
            total = counts.get(kind, len(examples))
            lines.append(f"#### {kind} ({total}{', first ' + str(len(examples)) + ' shown' if total > len(examples) else ''})")
            for ex in examples:
                lines.append(f"- `{ex['id']}` expected {json.dumps(ex['expected'], default=str)} | actual "
                             f"{json.dumps(ex['actual'], default=str)}")
                lines.append(f"  - inputs: {json.dumps(ex['inputs'], ensure_ascii=False, default=str)}")

    gd = result.get("gold") or {}
    lines += ["", "## Gold daily values and charges", ""]
    if "metrics" not in gd:
        lines.append(f"- {gd.get('note', 'not evaluated')}")
    else:
        m = gd["metrics"]
        lines += [f"- key rows {gd['expected_rows']}; compared {gd['compared']}; our rolled-up rows {gd['rolled_up_rows']} "
                  f"({gd['rows_not_in_key']} not in the key)",
                  f"- value: {m['value_match']}/{m['value_compared']} within {m['value_tolerance']} "
                  f"(max abs diff {_fmt(m['value_max_abs_diff'])})",
                  f"- charge: {m['charge_match']}/{m['charge_compared']} within {m['money_tolerance']} "
                  f"(max abs diff {_fmt(m['charge_max_abs_diff'])})",
                  f"- interval counts match: {m['counts_match']}/{gd['compared']}; label match: "
                  f"{m['label_match']}/{m['label_compared']}"]
        with_inputs("Gold mismatches (inputs: silver intervals per key, our gap reasons, assignment and rate rows in force)", gd)
    g = result["gaps"]
    lines += ["", "## Gap report", "", f"- expected {g['expected_total']} missing intervals {g['expected_by_cause']}"]
    if g.get("actual") is None:
        lines.append(f"- actual: {g.get('note')}")
    else:
        lines += [f"- ours {g['actual']} {g['actual_by_reason']}",
                  f"- slots in both {g['slots_in_both']}; only in key {g['only_in_key']}; only in ours {g['only_in_ours']}; "
                  f"slot precision {_fmt(g['slot_precision'])}, recall {_fmt(g['slot_recall'])}; reason accuracy "
                  f"{_fmt(g['reason_accuracy'])}", "", "| key cause | expected | ours (mapped) | tp | precision | recall |",
                  "|---|---|---|---|---|---|"]
        lines += [f"| {c} | {s['expected']} | {s['actual']} | {s['tp']} | {_fmt(s['precision'])} | {_fmt(s['recall'])} |"
                  for c, s in g["per_cause"].items()]
        lines += ["", "Cross-tab (key cause -> our reason):", ""]
        lines += [f"- {x['expected']} -> {x['actual']}: {x['count']}" for x in g["cross_tab"]]
        with_inputs("Gap mismatches (inputs: silver that day, quarantined records of the key, events that day)", g)
    lines.append("")
    return "\n".join(lines)


def run_evaluation(settings: Settings, run_id: str, config_path: Path | None = None) -> tuple[dict[str, Any], Path, Path]:
    """Evaluate ``run_id`` and write ``eval/run_id=<id>/evaluation.{json,md}``."""
    if config_path is None:
        spec_dir = settings.storage_root / "spec" / f"run_id={run_id}"
        spec_path = next(iter(sorted(spec_dir.glob("pipeline_spec*.json"))), None)
        if spec_path is None:
            raise FileNotFoundError(f"run {run_id} has no pipeline spec in {spec_dir}")
        config_path = find_config(settings.project_root, json.loads(spec_path.read_text("utf-8"))["rule_pack"])
    cfg = load_config(config_path)
    result = evaluate(cfg, load_answer_key(settings.project_root, cfg), load_run_outputs(settings.storage_root, run_id), run_id)
    folder = settings.storage_root / "eval" / f"run_id={run_id}"
    folder.mkdir(parents=True, exist_ok=True)
    json_path, md_path = folder / "evaluation.json", folder / "evaluation.md"
    json_path.write_text(json.dumps(result, indent=2, default=str, ensure_ascii=False), encoding="utf-8")
    md_path.write_text(render_markdown(result), encoding="utf-8")
    return result, json_path, md_path
