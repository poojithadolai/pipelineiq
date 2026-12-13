"""Lineage of generated code across deliveries: which stored version a changed table or entity evolves from.

The drift stage computes, from the previous APPROVED run (its spec and profile), the fingerprints that run's code was
registered under, per logical table (Bronze) and per entity (Silver), and saves them in ``drift_report.json``. The loops
read them as hints: with no exact fingerprint match, the approved version under the hinted fingerprint is the baseline
that gets evolved (instead of generating from scratch).
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any

from pipelineiq.codegen.registry import fingerprint, table_schema
from pipelineiq.codegen.silver_plan import build_silver_plans, plan_fingerprint
from pipelineiq.rulepack import RulePack
from pipelineiq.settings import Settings
from pipelineiq.table_identity import logical_table_id

DRIFT_REPORT = "drift_report.json"


def drift_dir(settings: Settings, run_id: str):
    return settings.storage_root / "drift" / f"run_id={run_id}"


def compute_lineage(previous_spec: Mapping[str, Any], previous_profile: Mapping[str, Any], pack: RulePack) -> dict[str, dict[str, str]]:
    """Fingerprints of the previous approved run's Bronze tables (by logical id) and Silver entities."""
    bronze = {logical_table_id(s["source_file"], s["table"]):
              fingerprint(table_schema(previous_profile, s["source_file"], s["table"]))
              for s in previous_spec["sources"]}
    silver = {e: plan_fingerprint(p) for e, p in build_silver_plans(previous_spec, pack, previous_profile).items()}
    return {"bronze": bronze, "silver": silver}


def load_lineage(settings: Settings, run_id: str) -> dict[str, dict[str, str]]:
    """The hints saved by the drift stage of ``run_id`` (empty when the run was not planned in drift mode)."""
    path = drift_dir(settings, run_id) / DRIFT_REPORT
    if not path.is_file():
        return {}
    return json.loads(path.read_text(encoding="utf-8")).get("lineage") or {}
