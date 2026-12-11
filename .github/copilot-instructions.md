# PipelineIQ - always-on rules

PipelineIQ is a multi-agent data engineering accelerator (Nalora Forge hackathon). It turns raw smart-meter files (CSV, JSON, Parquet, XLSX) into a tested Landing-Bronze-Silver-Gold pipeline with quarantine and reason codes, a row-level reconciliation proof, human approval for low-confidence decisions, a self-healing agent, PII masking before any LLM call, and swappable rule packs. Full details: `docs/PROJECT_CONTEXT.md` (read only the sections a task names).

## Principles
1. Agents write code, tests and fixes. Deterministic gates (static checks, sandbox, tests) decide acceptance. An agent never grades itself.
2. The LLM never sees bulk data: only schema, stats, rules and MASKED samples. A masking gate precedes every LLM call and every prompt is logged.
3. Generate once, run many: generated code is saved under `generated/` and runs deterministically on full data with no LLM.
4. The Test Generator never sees generated code. The Code Generator never sees the answer key.
5. Never open, read or use anything under `data/synthetic/**/ground_truth/` (answer key, evaluator only), and do not open large data files; use code to inspect them.
6. Reconciliation must balance: landed = silver + quarantine, per record.
7. Keep it simple: plain Python, no extra frameworks, no Great Expectations. Professional names.

## Stack
WSL2 Ubuntu, Python 3.12, venv `.venv`, run `source scripts/env.sh` first. Polars + DuckDB + Parquet under `STORAGE_ROOT`. Airflow 3.3.2. Postgres 16 `pipelineiq_ops`. Secrets in Vault (`secret/llm`), DB passwords in `.env`; never hard-code or print secrets. LLM: Azure Foundry, OpenAI v1 Responses API, deployment `gpt-6-luna` (`OpenAI(base_url=endpoint.rstrip("/") + "/openai/v1/")`, `client.responses.create(model=..., input=...)`, `output_text`). Code in `src/pipelineiq/`, scripts in `scripts/`, tests in `tests/` (pytest).

## How to work (credits are limited)
- Do the task in the prompt directly. No confirmation questions, no plan-only replies, no restating these rules or file contents.
- Read only files the task needs. Do not re-read files you just wrote.
- Write code and tests together, run pytest, fix until green, then reply in under 150 words: files created, test result, commands I should run.
- Type hints and short docstrings. One step per prompt; do not start the next step.
