# PipelineIQ

PipelineIQ is a multi-agent data engineering accelerator (Nalora Forge AI Hackathon, Theme 1: Agentic + Data Engineering). It turns raw smart-meter files (CSV, JSON, Parquet, XLSX) into a tested Landing - Bronze - Silver - Gold pipeline with quarantine and reason codes, a row-level reconciliation proof, human approval of low-confidence decisions, a self-healing code loop, PII masking before any LLM call, and swappable rule packs. Agents write the code; deterministic gates decide whether it is accepted; the generated code then runs on the full data with no LLM at all.

## What makes it different
- **Agents write code, deterministic gates decide.** A Code Generator writes a loader or transform, a separate Test Generator (which never sees the code) writes tests, and static checks, a sandbox and the tests accept or reject. A Healer patches failures (max 3 heals, same-failure-twice rule). An agent never grades itself; confidence of every planning decision is computed by code.
- **Generate once, run many.** Accepted code is stored under `generated/` by fingerprint and re-run deterministically. A second run makes zero LLM calls. When a schema changes, the stored code is *evolved* from its previous version instead of regenerated.
- **PII is masked before any LLM call.** The LLM sees only schema, statistics, rule packs and masked samples, never bulk data. The masking gate (Presidio + known entities + column policy) is code, runs before every call, and every prompt is logged in `prompt_audit_log`.
- **Every record is accounted for.** For every source table: landed = Bronze = Silver + quarantine, per record, with a reason code for every quarantined row. Gold totals are checked against Silver.
- **People stay in control.** Low-confidence decisions wait for a human approval, by design; the system never approves them itself. Only the decisions the data does not settle are asked (8 of 27 in the demo run), each with its evidence.

## Architecture
```mermaid
flowchart LR
  SRC[Source files<br/>CSV JSON Parquet XLSX] --> LAND[Landing<br/>sha256 checksums]
  LAND --> PROF[Deterministic profiler]
  PROF --> MASK{{Masking gate}}
  MASK --> PA[Profiler agent<br/>column roles]
  PA --> PL[Planner<br/>spec + code-computed confidence]
  PL --> HUM{{Human approval<br/>low-confidence decisions}}
  HUM --> BR[Bronze<br/>raw rows + lineage]
  BR --> SI[Silver<br/>validated records]
  BR --> Q[Quarantine<br/>reason codes]
  SI --> GO[Gold<br/>daily usage, charge, gap report]
  subgraph LOOP[Generate - test - heal, per table / entity / output]
    CG[Code Generator] --> SB[Static check + sandbox]
    TG[Test Generator<br/>never sees code] --> SB
    SB -->|fail| HE[Healer<br/>max 3 heals]
    HE --> SB
  end
  LOOP -.stored code, reused with no LLM.-> REG[(Registry generated/)]
  REG -.-> BR
  REG -.-> SI
  REG -.-> GO
  BR --> REC{{Reconciliation<br/>landed = silver + quarantine}}
  SI --> REC
  Q --> REC
  RP[(Rule pack<br/>domain knowledge)] --> PL
  RP --> SI
  RP --> GO
  AF[Airflow DAG] -.orchestrates.-> LAND
```
Airflow runs the stages (`landing_and_profile -> drift_check -> profiler_agent -> planner -> approval_gate -> bronze -> silver -> gold -> run_report`). The platform in `src/` is domain-neutral; a telecom fixture in the tests proves it.

## Results
All numbers come from files under `data/lake/` (reconciliation, evaluation, equivalence). Run `run_20261211T103216Z` is the original run; `run_20261214T054614Z` is the schema-drifted delivery of the same data.

| Check | Original run | Drifted run |
|---|---|---|
| Landed = Bronze rows | 19,451 = 19,451 | 19,451 = 19,451 |
| Silver + quarantine | 18,511 + 940 | 18,511 + 940 |
| Reconciliation status (Bronze / Silver / Gold) | ok / ok / ok | ok / ok / ok |
| Gold slots present of expected | 8,900 of 9,600 (700 missing, all listed in the gap report) | 8,900 of 9,600 |
| Label accuracy vs answer key (status + primary reason) | 1.0000 (0 mismatches of 19,451) | not evaluated |
| Value / timestamp match rate | 1.0000 / 1.0000 | not evaluated |
| PII spans leaked | 0 | not evaluated |
| Gold daily value / charge match | 1.0000 / 1.0000 | not evaluated |
| Gap reason accuracy | 0.9814 | not evaluated |
| Equivalence of drifted run vs original | | EQUIVALENT, 0 differences over 28 layer/entity comparisons |

The evaluation reads an answer key that only the evaluator may open; no agent ever sees it (`data/lake/eval/run_id=run_20261211T103216Z/evaluation.md`).

**Airflow.** The DAG ran end to end twice, nine of nine tasks green and zero LLM calls both times: once in resume mode on `run_20261211T103216Z` (profiler and planner skipped because an approved spec exists), and once on a new drift run, `run_20261215T054443Z`: landing, `drift_check` (two column renames detected, scores 0.905 and 0.892), one human approval, then Bronze, Silver, Gold and the report, with output equivalent to the earlier runs.

## Schema drift in five lines
1. A new delivery of a known source arrives with a renamed column, a renamed value header and an extra column.
2. A deterministic detector compares it with the previous approved run and writes typed findings (rename candidates with a computed score, added, removed, type, format, row count).
3. The planner inherits every unchanged decision and asks a human ONE question per changed table, with evidence; an unused extra column is auto-accepted and dropped from Silver with a logged reason.
4. Only the changed units are evolved from their previous code (new blind tests, at most 3 heals, fresh generation only if that fails); everything else is reused with zero LLM calls.
5. In the demo run, 3 findings and one approval were needed, and `compare_runs.py` proves the drifted run's Silver, quarantine and Gold equal the original's.

Drift mode needs every table to pair one-to-one with the previous run (otherwise full planning runs), and the rename scoring thresholds are our own design choices.

## How to run
Prerequisites: WSL or Linux, Python 3.12+, PostgreSQL 16, HashiCorp Vault, an LLM endpoint (OpenAI Responses API compatible).

1. Install: `python -m venv .venv && source .venv/bin/activate && pip install -e ".[dev]" && python -m spacy download en_core_web_sm`
2. Configure: `cp .env.example .env` and edit the local values (the file is git-ignored; it holds no LLM key). Create the Postgres database `pipelineiq_ops` with role `svc_pipelineiq`, and `airflow_metadata` with role `svc_airflow` (passwords as in `.env`).
3. Start Postgres: `sudo service postgresql start`, then `source scripts/env.sh && python scripts/ops/init_ops_db.py`.
4. Terminal 1, Vault dev mode (in memory, leave it running): `source scripts/env.sh && vault server -dev -dev-root-token-id="$VAULT_TOKEN" -dev-listen-address=127.0.0.1:8200`
5. Terminal 2: `source scripts/env.sh && scripts/vault/seed_llm_secret.sh`. It asks for endpoint, key (hidden) and model; they go straight into Vault `secret/llm`. Repeat every time Vault restarts.
6. One run, in order (each stage is a script; replace `RUN` with the run id printed by the first one):
   ```
   python scripts/pipeline/run_landing_and_profile.py        # lands data/synthetic/utilities_smart_meter_v1, profiles it, prints the run id
   python scripts/pipeline/run_profiler_agent.py RUN         # LLM
   python scripts/pipeline/run_planner.py RUN                # LLM
   python scripts/pipeline/approvals.py list --run RUN --status pending
   python scripts/pipeline/approvals.py approve ID           # review with `show ID` first
   python scripts/pipeline/approvals.py finalize RUN
   python scripts/pipeline/run_bronze.py RUN
   python scripts/pipeline/run_silver.py RUN
   python scripts/pipeline/run_gold.py RUN
   python scripts/pipeline/build_run_report.py RUN           # HTML report in data/lake/report/
   python scripts/pipeline/run_evaluation.py RUN             # optional, dev only: compares with the answer key
   ```
   Re-running the Bronze/Silver/Gold scripts makes zero LLM calls. The drift demo is described in `docs/PROJECT_STATE.md` ("How to run Step 10").
7. Tests (fake LLM, no secrets needed; the Postgres integration test skips if the database is down): `source scripts/env.sh && pytest -q`
8. Airflow (stopped by default): `source scripts/env.sh && airflow standalone`, then in another terminal `airflow dags unpause pipelineiq && airflow dags trigger pipelineiq`. The DAG waits at `approval_gate` until you approve and finalize.

## Repository layout
- `src/pipelineiq/` platform: `landing`, `profiler`, `masking`, `guarded_llm`, `agents/` (agent definitions are markdown), `spec`, `confidence`, `codegen/` (registry, sandbox, Bronze/Silver/Gold loops), `drift*`, `equivalence`, `report`, `orchestration`, `evaluation/`.
- `rulepacks/<pack>/` domain knowledge: entities, rules, reason codes, Gold definitions, PII policy, domain brief.
- `scripts/` entry points (`pipeline/`, `ops/`, `vault/`, `demo/`, `dev/`); `dags/` Airflow DAGs; `sql/` ops schema.
- `data/synthetic/` the dataset; `data/lake/` run outputs (git-ignored); `generated/` code registry lives under the lake.
- `tests/` unit and integration tests with a fake LLM and a telecom fixture; `docs/` project state, knowledge graph (`KNOWLEDGE_GRAPH.md`), design notes.

## Rule packs
A rule pack is a folder under `rulepacks/` with `rule_pack.yaml` (entities and fields with roles, reason codes, validation rules, approval policy, Gold definitions), `pii_policy.yaml` and `domain_brief.md`. To add one: copy `rulepacks/utilities_smart_meter/`, edit the files, validate with `pipelineiq.rulepack.load_rule_pack`, and land a dataset with that pack name. Nothing in `src/` changes. `tests/fixtures/rulepacks/telecom_min/` is a minimal second pack used by the tests.

## Data
`data/synthetic/` is synthetic, generated data (20 meters, 480 half-hours, with injected quality problems); it contains no real people. Its `ground_truth/` folder is the answer key, read only by the evaluator.

## Credits and acknowledgements
- **Data sources.** We generated the synthetic dataset ourselves, with the help of Claude, from three open datasets: [Low Carbon London smart meter data](https://data.4tu.nl/datasets/fbbe775b-48d8-469f-a39b-b64488bfd6fd/1) (4TU.ResearchData, CC BY 4.0), [UCI Individual Household Electric Power Consumption](https://archive.ics.uci.edu/dataset/235/individual+household+electric+power+consumption) and [UCI ElectricityLoadDiagrams 2011-2014](https://archive.ics.uci.edu/dataset/321/electricityloaddiagrams20112014). Our data dictionary records the sources as CC BY 4.0. We changed the data: we selected and reshaped it, replaced meter, customer, tariff and personal values with synthetic ones, linked voltage from a different dataset synthetically, and injected quality problems. The credit is repeated in `data/synthetic/utilities_smart_meter_v1/DATA_DICTIONARY.md`.
- **Open-source tools.** PipelineIQ builds on Polars, DuckDB, PyArrow, openpyxl, Pydantic, PyYAML, Microsoft Presidio, spaCy, Apache Airflow, PostgreSQL, HashiCorp Vault (with hvac), the OpenAI Python SDK and pytest. Each keeps its own license.
- **AI assistance.** We used Claude Code (Anthropic) to help write code, tests and documentation and to generate the dataset. The team directed and reviewed the work. At run time the agents call an LLM hosted on Azure Foundry.
- **Originality.** The code, rule pack, tests and documents in this repository are our own work, apart from the third-party tools and datasets above.

## Security notes
- No keys in the repo. `.env` is git-ignored and `.env.example` holds placeholders only. The LLM endpoint and key live only in Vault (`secret/llm`), entered interactively; scripts read them at run time and never print them.
- Vault runs in dev mode (in memory): the secret must be re-seeded after each restart. Production would use a persistent Vault.
- Masking is deterministic code before every LLM call; prompts are audited. Statistical PII detection can miss unusual phrasing (the evaluator measured 0 leaked spans on this dataset, not a guarantee in general).
- Generated code is checked statically and run in a subprocess sandbox with a restricted environment. The sandbox is **not** a hard security boundary (no chroot or container), so do not run it on untrusted data or with untrusted agent definitions.

## Known limitations
We state these openly so you can judge what the results do and do not show.
- **One dataset, one real rule pack.** Everything was measured on one synthetic smart-meter dataset. The telecom pack is a small test fixture that proves the engine is domain-neutral in tests; it has not been run end to end with a real LLM on its own dataset. A new domain needs a new rule pack, and a new source may need a reader change (the JSON reader assumes the AMI payload shape).
- **The sandbox is a safety layer, not a hard boundary.** Generated code is reviewed statically and run in a restricted subprocess. There is no chroot or container (see Security notes).
- **13 gap intervals are left UNEXPLAINED on purpose.** Their source timestamp is invalid, so they cannot be placed on the time grid. The gap report does not guess a reason for them, which is why gap-reason accuracy is 0.9814 (687 of 700) and not 1.0.
