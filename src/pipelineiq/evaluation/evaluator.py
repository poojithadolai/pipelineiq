"""Evaluator: the ONLY module that reads a dataset's answer key (``<dataset_dir>/ground_truth/``).

A measuring instrument, never an input to generation: nothing in the planner, profiler, rule pack loader, code
generation or any prompt builder imports this package, and its output (``data/lake/eval/``) is read by no agent.
Comparison is at record level (by record_ref) between the run's Silver + quarantine outputs and the key:
classification (silver vs quarantine, primary reason code), flags, canonical values and timestamps, masked text,
row counts per layer and the gap report. Dataset-specific names live in ``config/evaluation/<dataset>.yaml``.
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


@dataclass
class RunOutputs:
    silver: dict[str, tuple[str, dict[str, Any]]]  # record_ref -> (entity, silver row)
    quarantine: dict[str, tuple[str, dict[str, Any]]]  # record_ref -> (entity, quarantine row)
    bronze_raw: dict[str, dict[str, Any]] = field(default_factory=dict)  # record_ref -> raw Bronze values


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
    return AnswerKey(_csv(key / cfg["outcomes"]), _csv(key / cfg["pii"]) if cfg.get("pii") else [],
                     _csv(key / cfg["gaps"]) if cfg.get("gaps") else [], manifest)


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
    return RunOutputs(silver, quarantine, raw)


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
        "gaps": {"expected_total": len(key.gaps),
                 "expected_by_cause": dict(Counter(g.get(cfg.get("gap_columns", {}).get("cause", "cause"), "")
                                                   for g in key.gaps)),
                 "actual": None, "note": "the pipeline produces no gap report yet (Gold step)"},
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
             f"unexpected output records: {h['unexpected_output_records']}", "",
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
    g = result["gaps"]
    lines += ["", "## Gap report", "", f"- expected {g['expected_total']} missing intervals {g['expected_by_cause']}; "
              f"actual: {g['note']}", ""]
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
