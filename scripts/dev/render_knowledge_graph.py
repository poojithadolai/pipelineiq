"""Render docs/KNOWLEDGE_GRAPH.yaml into docs/KNOWLEDGE_GRAPH.md (Mermaid diagram plus tables).

Usage: python scripts/dev/render_knowledge_graph.py
Also validates the graph: duplicate ids, edges that point to unknown nodes.
"""

from __future__ import annotations

import re
import sys
from collections import defaultdict
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
SRC = ROOT / "docs" / "KNOWLEDGE_GRAPH.yaml"
OUT = ROOT / "docs" / "KNOWLEDGE_GRAPH.md"
TITLES = {
    "principle": "Principles", "layer": "Data layers", "component": "Platform components", "agent": "Agents",
    "config": "Configuration", "data_asset": "Data assets", "db_table": "Ops database tables",
    "script": "Scripts", "external": "External services", "decision": "Decisions", "step": "Build steps",
}
DIAGRAM_TYPES = ("layer", "component", "agent", "data_asset", "db_table", "external", "config")


def label(text: str) -> str:
    return re.sub(r'["\[\]{}()<>]', " ", str(text)).strip()


def main() -> int:
    graph = yaml.safe_load(SRC.read_text(encoding="utf-8"))
    nodes = {}
    errors = []
    for n in graph["nodes"]:
        if n["id"] in nodes:
            errors.append(f"duplicate node id {n['id']}")
        nodes[n["id"]] = n
    for e in graph["edges"]:
        for end in ("from", "to"):
            if e[end] not in nodes:
                errors.append(f"edge {e['from']} -> {e['to']}: unknown node {e[end]}")
    if errors:
        print("\n".join(errors))
        return 1

    lines = ["# PipelineIQ knowledge graph (generated - edit KNOWLEDGE_GRAPH.yaml, not this file)", "",
             f"Updated: {graph.get('updated')}. Nodes: {len(nodes)}, edges: {len(graph['edges'])}.", "",
             "```mermaid", "flowchart LR"]
    by_type = defaultdict(list)
    for n in nodes.values():
        by_type[n["type"]].append(n)
    for t in DIAGRAM_TYPES:
        if by_type[t]:
            lines.append(f"  subgraph {t}s[{TITLES[t]}]")
            for n in by_type[t]:
                lines.append(f'    {n["id"]}["{label(n["name"])}"]')
            lines.append("  end")
    shown = {n["id"] for t in DIAGRAM_TYPES for n in by_type[t]}
    for e in graph["edges"]:
        if e["from"] in shown and e["to"] in shown:
            lines.append(f'  {e["from"]} -->|{label(e["rel"])[:28]}| {e["to"]}')
    for n in nodes.values():
        if n.get("status") == "pending" and n["id"] in shown:
            lines.append(f"  style {n['id']} stroke-dasharray: 5 5")
    lines += ["```", "", "Dashed boxes are pending (not built yet).", ""]
    for t, title in TITLES.items():
        if not by_type[t]:
            continue
        lines += [f"## {title}", "", "| id | name | status | path / note |", "|---|---|---|---|"]
        for n in by_type[t]:
            extra = n.get("path") or n.get("note") or ""
            lines.append(f"| {n['id']} | {n['name']} | {n.get('status', '')} | {extra} |")
        lines.append("")
    OUT.write_text("\n".join(lines), encoding="utf-8")
    print(f"wrote {OUT.relative_to(ROOT)}: {len(nodes)} nodes, {len(graph['edges'])} edges")
    return 0


if __name__ == "__main__":
    sys.exit(main())
