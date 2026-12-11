# PipelineIQ - instructions for Claude (read first)

PipelineIQ is a multi-agent data engineering accelerator built for the Nalora Forge AI Hackathon (Theme 1, Agentic + Data Engineering) by Poojitha Dolai (Techwave, Hyderabad). It turns raw smart-meter files (CSV, JSON, Parquet, XLSX) into a tested Landing-Bronze-Silver-Gold pipeline with quarantine and reason codes, a row-level reconciliation proof, human approval of low-confidence decisions, a self-healing agent, PII masking before any LLM call, and swappable rule packs.

## Read in this order (cheap, do it once per session)
1. `docs/PROJECT_STATE.md` - what is done, what is next, decisions and why, runbook, known gaps.
2. `docs/KNOWLEDGE_GRAPH.yaml` - machine-readable map of components, data, agents, tables and how they connect (`docs/KNOWLEDGE_GRAPH.md` is the rendered diagram).
3. `docs/PROJECT_CONTEXT.md` - full architecture, workflow and dataset description (read only the sections you need).
4. `docs/STEP_4_PLAN.md` - the next step's spec and the roadmap.
Trust the code over the docs. If they disagree, fix the docs and say so.

## Principles (never break)
1. Agents write code, tests and fixes; deterministic gates (static checks, sandbox, tests) decide acceptance. An agent never grades itself.
2. The LLM never sees bulk data: only schema, statistics, rule packs and MASKED samples. The masking gate runs before every LLM call and every prompt is logged (`prompt_audit_log`).
3. Generate once, run many: generated code is saved under `generated/` and runs deterministically on full data with no LLM.
4. The Test Generator never sees generated code. The Code Generator never sees the answer key.
5. NEVER open or use `data/synthetic/**/ground_truth/` (the answer key). Only the future evaluator reads it.
6. Reconciliation must balance: landed = silver + quarantine, per record.
7. `src/` stays domain-neutral: no dataset column or file names. Domain knowledge lives in `rulepacks/<pack>/`. A telecom fixture proves this in tests.
8. Keep it simple: plain Python, no agent frameworks, no Great Expectations. Professional names. Accuracy matters more than cost.
9. Never print, store or commit secrets. The LLM key lives only in Vault (`secret/llm`); the user re-seeds it with `scripts/vault/seed_llm_secret.sh` each time Vault starts. Never run real-LLM scripts yourself unless asked; the user runs them.

## Working rules (limits are tight)
- Do the task directly; no restating of these rules, no long plans, no re-reading files you just wrote. Replies under 150 words unless asked.
- Write code and tests together, run `pytest -q`, fix until green. Run commands inside WSL (`source scripts/env.sh` first). Postgres must be running for the integration tests.
- One step per task; do not start the next step.
- The user is not a shell expert: give exact copy-paste commands, no placeholders such as `<key>`.

## Keep the memory current (important)
At the end of every step: (1) update `docs/PROJECT_STATE.md` (status table, decisions, gaps), (2) update `docs/KNOWLEDGE_GRAPH.yaml` for every new or changed component, table, agent, rule or decision, (3) run `python scripts/dev/render_knowledge_graph.py`, (4) commit with a message "Step N: ...". Another Claude account will resume from these files alone.
