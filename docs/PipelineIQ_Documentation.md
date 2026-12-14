# PipelineIQ: Project Documentation

Multi-agent data engineering accelerator. Built for the Nalora Forge AI Hackathon, Theme 1 (Agentic + Data Engineering).

## Contents

1. Executive summary
2. Business problem and use case
3. Solution overview and key principles
4. Functional description
5. Architecture
6. End-to-end workflow
7. Agents
8. Data model
9. Technology stack and tools
10. Security and governance
11. Testing and evaluation approach
12. Results
13. Limitations and risks
14. Future work
15. How to run it
16. Repository map
17. Glossary
18. Items to confirm

---

## 1. Executive summary

**In plain words.** Organisations receive data from many systems, in many file formats, with blanks, duplicates, impossible dates and unknown identifiers. Turning those files into numbers a business can trust normally takes engineers weeks of hand-written code, and the code breaks whenever a supplier changes a column name.

PipelineIQ automates that work. AI "agents" (software workers that each do one narrow job) read the files, propose how to clean them and write the cleaning code. We never trust the agents' own judgement of their work. Automated checks (static code review, tests, a sandbox and arithmetic gates) decide whether code may run, and people approve the decisions the system is unsure about. Personal data is masked before any text reaches an AI model. Records that fail a business rule are never deleted: they are set aside in a quarantine area with a reason code, so every record can be accounted for.

We demonstrated PipelineIQ on electricity smart-meter data: 7 files in four formats holding 19,451 records. The system produced three layers of increasingly trusted data (Bronze: raw, Silver: validated, Gold: business summaries), and the arithmetic balances exactly: 19,451 landed records equal 18,511 clean records plus 940 quarantined records. An independent comparison against a separate answer key found every record classified correctly and no personal data leaked. Once the code has been generated and tested, re-running the pipeline needs no AI calls at all. When a supplier renamed two fields and added one, the system detected the change, asked one person for one approval, rebuilt only 2 of the 20 code units and produced output identical to the original run.

The engine itself contains no electricity-specific knowledge. All domain knowledge lives in a swappable "rule pack", and a small telecom pack in our tests runs through the same engine.

---

## 2. Business problem and use case

### 2.1 Summary

A power utility collects half-hourly readings from meters through several systems. The data arrives as CSV, JSON, Parquet and Excel files. Before anyone can bill customers or report consumption, the data must be cleaned, validated and combined. Today this is slow, depends on a few specialists, and is fragile.

### 2.2 Who benefits

| Group | Benefit |
|---|---|
| Billing and finance teams | Daily energy and charge figures they can reconcile to the record |
| Data engineers | Generated, tested and versioned loaders instead of hand-written ones; automatic adaptation to schema changes |
| Data governance and compliance | PII masked before any AI call, a prompt audit log, human approval of risky decisions |
| Business leaders | A run report showing exactly what was accepted, set aside and why |

### 2.3 What goes wrong today

- Readings are blank, duplicated, negative, implausibly large or carry impossible dates (for example 30 February).
- Readings refer to meters or customers that do not exist in the reference data.
- Different systems use different units (Wh versus kWh), timestamp conventions and date formats.
- A supplier renames a column and the hand-written loader silently breaks or drops data.
- Bad records are deleted or silently fixed, so totals cannot be reconciled afterwards.
- Personal data (names, addresses, phone numbers, emails) appears in free text and must not reach external AI services.

### 2.4 The demonstration dataset

The synthetic dataset in `data/synthetic/utilities_smart_meter_v1` is described by its own `DATA_DICTIONARY.md`. It contains source extracts (an MDM half-hourly CSV, an AMI gateway JSON payload file, an AMI voltage Parquet file, a field-operations Excel workbook) and reference data (customer master, customer tariff assignments, tariff master). It is synthetic, generated data with injected quality problems. It contains no real people.

---

## 3. Solution overview and key principles

### 3.1 Summary

PipelineIQ follows seven rules. They are enforced in code, and several have tests that fail if they are broken.

### 3.2 Principles

| # | Principle | How it is enforced |
|---|---|---|
| 1 | **Agents write code, deterministic gates decide.** An agent never grades itself. | Generated code must pass an AST static check, run in a sandbox and pass tests written by a different agent, plus platform gates (schema, conservation, reason codes, determinism). Confidence of planning decisions is computed by code, never reported by the model. |
| 2 | **PII is masked before any LLM call.** The LLM sees only schema, statistics, rule packs and masked samples. | `GuardedLLM` masks every prompt through the masking gate, logs it in `prompt_audit_log` and validates the reply against a schema. |
| 3 | **Generate once, run many.** | Accepted code is stored under `generated/<fingerprint>/v<N>/` and reused by fingerprint with no LLM call. |
| 4 | **Blind roles.** The Test Generator never sees the code; the Code Generator never sees the answer key. | Separate agents with separate inputs; tests assert the prompts exclude code and key content. |
| 5 | **Human approval for low-confidence decisions.** | The approval policy in the rule pack decides which decisions need a person; the spec cannot be finalised until they are approved. |
| 6 | **Quarantine with reason codes; reconcile every record.** | Silver never drops a record: each goes to Silver or quarantine, and reconciliation checks landed = Bronze = Silver + quarantine. |
| 7 | **Self-healing with limits.** | A Healer agent patches failing code at most 3 times per unit; the same failing assertion after two heals triggers one blind regeneration of the tests; after that a person is asked. |
| 8 | **Domain-neutral engine, swappable rule packs.** | `src/` contains no dataset column names; a test scans it for domain words; a telecom fixture proves neutrality. |

---

## 4. Functional description

### 4.1 Summary

Data flows through three layers. **Bronze** keeps every record exactly as received. **Silver** cleans and validates records and separates good from bad. **Gold** produces the business figures: daily energy, daily charges and a report of missing readings.

### 4.2 Landing

Source and reference files are copied byte-for-byte into an immutable run folder (`data/lake/landing/run_id=<id>/`). Each file is registered in the ops database with its SHA-256 checksum and compared to the dataset manifest. A run id has the form `run_<timestamp>Z`.

### 4.3 Bronze layer

Bronze holds the raw rows of one source table exactly as landed, plus lineage columns (`record_ref`, `source_file`, `locator`, `load_ts`, `run_id`). It never cleans, types, renames, filters or drops anything. All values are strings. There is one generated loader per source table (9 tables in the demonstration). Bronze is verified by deterministic reconciliation against the landed row counts and record references.

### 4.4 Silver layer and quarantine

Silver is built per logical entity (8 in the utilities pack: `meter_reading`, `voltage_reading`, `meter_event`, `manual_read`, `meter_registry`, `customer`, `customer_tariff`, `tariff`). The generated transform applies, in a fixed order: schema mapping, trim and cast, unit conversion, timestamp parse and shift, flags, and finally the pack's validation rules. Every record goes either to Silver or to quarantine; a record is never dropped.

A quarantined record carries a **primary reason code** (chosen by the pack's precedence list) and the list of every rule that fired. The utilities pack defines twelve quarantine reason codes:

| Code | Meaning |
|---|---|
| BAD_TIMESTAMP | Timestamp is not a valid date or time |
| MISSING_VALUE | Record has no measurement value |
| NEG_CONSUMPTION | Negative energy value |
| OUTLIER_SPIKE | Energy above the maximum plausible value per interval |
| VOLTAGE_OUT_OF_RANGE | Voltage outside the valid range |
| ORPHAN_METER | Meter is not in the meter registry |
| RETIRED_METER_READING | Reading lies outside the meter's install and removal window |
| UNKNOWN_CUSTOMER | Customer does not exist in the customer master |
| INVALID_TARIFF_CODE | Tariff code does not exist in the tariff master |
| REGISTER_DECREASE | Cumulative register reading decreased for a meter |
| DUP_CONFLICT | Same key with different values; all copies are quarantined |
| DUP_EXACT | Later copy of an exact duplicate; the first copy is kept |

Precedence order (highest first): BAD_TIMESTAMP, MISSING_VALUE, NEG_CONSUMPTION, OUTLIER_SPIKE, VOLTAGE_OUT_OF_RANGE, ORPHAN_METER, RETIRED_METER_READING, UNKNOWN_CUSTOMER, INVALID_TARIFF_CODE, REGISTER_DECREASE, DUP_CONFLICT, DUP_EXACT.

**Flags** mark records that are kept but were changed or noteworthy. There are four: `UNIT_CONVERTED` (Wh converted to kWh), `SCHEMA_MAPPED` (a drifted source field name mapped to the canonical field), `DATE_PARSED` (text date parsed to a timestamp) and `PII_MASKED` (personal data found in free text and masked).

Before the generated transform runs, a platform pre-step masks personal data and free text and adds the sequence column and masking flags. Reference rules (for example "the meter must exist") use the validated Silver of the referenced entity.

### 4.5 Gold layer

Gold aggregates validated Silver rows per meter and calendar day on an expected time grid (48 half-hour slots per UTC day in the utilities pack). Three outputs are declared in the rule pack:

- `daily_consumption`: kWh per meter and day with completeness (slots present versus expected).
- `daily_charge`: energy charge plus standing charge per meter and day, by tariff. Prices come from a chain of lookups (meter, customer, tariff assignment in force, tariff version in force) with start-inclusive, end-exclusive validity windows, and an off-peak window rate.
- `gap_report`: every expected half-hour without a Silver reading, with exactly one reason (precedence QUARANTINED, EXPLAINED_BY_EVENT, UNEXPLAINED). An outage event explains the slots until the next power restore.

Nothing is estimated: a day with missing slots is marked incomplete. Gold reconciliation checks that the energy total in Gold equals the Silver total on the grid and that expected slots equal present slots plus missing slots.

### 4.6 Reconciliation

The governing rule is:

> landed rows = Bronze rows = Silver rows + quarantine rows, per source table and in total.

It is checked deterministically after Bronze and Silver (`reconciliation.json` in each layer folder). The run fails if it does not balance. The report builder reads only these files, so its totals are never typed by hand.

### 4.7 Human approvals

The Planner proposes a pipeline specification (column mappings, transformations, rule bindings and decisions). Code computes a confidence tier (HIGH, MEDIUM or LOW) for each decision from the evidence kind (declared in data, stated in the domain brief, or inferred), the coverage of the evidence and the number of competing interpretations. The rule pack's `approval_policy` decides which decisions need a person: here all LOW decisions, and timestamp-semantics and unit-handling decisions when the data does not declare them. Each pending decision becomes a row in `approval_request`. A person can approve, reject (with a comment) or change (choosing a listed alternative). The spec is finalised (`pipeline_spec.approved.json`, with a content hash and approver list) only when every required decision is approved or changed.

### 4.8 Schema drift handling

When a new delivery of an already-known source arrives with a changed schema, the pipeline:

1. **Detects** the drift deterministically by comparing the new profile with the previous approved run, table by table (tables are paired by logical identity: file-name stem without digit-only parts, extension and sheet/table).
2. **Reports typed findings**: `COLUMN_RENAMED_CANDIDATE` (with a score computed from value patterns and name similarity), `COLUMN_ADDED`, `COLUMN_REMOVED`, `TYPE_CHANGED`, `FORMAT_CHANGED`, `ROWCOUNT_CHANGED`.
3. **Plans in drift mode** without any LLM: unchanged decisions are inherited (no re-approval), and each table with a change that touches the previous spec gets exactly one approval request with evidence. An added column that no rule uses is auto-accepted, kept in Bronze and dropped from Silver with a logged reason.
4. **Evolves** the stored code instead of regenerating: the previous approved version is the baseline, new tests are generated blind from the new spec, and the Healer patches the old code (at most 3 heals). Only if evolution fails does a fresh generation follow.
5. **Re-validates and reconciles** exactly as for any run, records the code diff and the parent version in the registry, and can be proven equivalent to the earlier run with `compare_runs.py`.

---

## 5. Architecture

### 5.1 Summary

PipelineIQ is a set of small Python modules and scripts. Files and results live in a lake folder (Parquet and JSON). Run metadata, approvals and audit logs live in PostgreSQL. LLM credentials live only in Vault. Airflow orchestrates the stages by calling the same scripts you can run by hand.

### 5.2 High-level diagram

```mermaid
flowchart LR
  SRC["Source files<br/>CSV JSON Parquet Excel"] --> LAND["Landing<br/>byte copy plus SHA-256"]
  LAND --> PROF["Deterministic profiler"]
  PROF --> GATE{{"Masking gate"}}
  GATE --> AG["Profiler and Planner agents"]
  AG --> SPEC["Pipeline spec<br/>decisions with computed confidence"]
  SPEC --> HUM{{"Human approval"}}
  HUM --> BR["Bronze"]
  BR --> SI["Silver"]
  BR --> Q["Quarantine<br/>with reason codes"]
  SI --> GO["Gold"]
  CG["Code agents<br/>generate, test, heal"] -.-> REG[("Code registry")]
  REG -.-> BR
  REG -.-> SI
  REG -.-> GO
  BR --> REC{{"Reconciliation"}}
  SI --> REC
  Q --> REC
  GO --> REP["Run report"]
  REC --> REP
  PACK[("Rule pack")] --> AG
  PACK --> SI
  PACK --> GO
```

### 5.3 Component diagram

```mermaid
flowchart TB
  subgraph Orchestration
    DAG["Airflow DAG pipelineiq"]
    ORCH["orchestration.py"]
    SCR["scripts/pipeline/*.py"]
  end
  subgraph Platform["src/pipelineiq"]
    LANDING["landing.py"]
    PROFILER["profiler.py<br/>profile_signals.py<br/>profile_inventory.py"]
    MASK["masking.py"]
    GLLM["guarded_llm.py<br/>llm.py<br/>credentials.py"]
    AGENTS["agents/<br/>profiler, planner,<br/>code, test, healer"]
    SPECM["spec.py<br/>confidence.py<br/>spec_approval.py"]
    DRIFTM["drift.py<br/>drift_plan.py<br/>table_identity.py"]
    CODEGEN["codegen/<br/>loops, contracts,<br/>sandbox, static_check,<br/>gates, registry"]
    EVAL["evaluation/evaluator.py"]
    REPORT["report.py<br/>equivalence.py"]
    OPS["ops_store.py<br/>settings.py"]
  end
  subgraph Stores
    PG[("PostgreSQL<br/>pipelineiq_ops")]
    LAKE[("Lake<br/>Parquet and JSON")]
    VAULT[("Vault<br/>secret/llm")]
    PACKS[("rulepacks/")]
  end
  DAG --> ORCH --> SCR
  SCR --> LANDING
  SCR --> PROFILER
  SCR --> AGENTS
  SCR --> DRIFTM
  SCR --> CODEGEN
  SCR --> REPORT
  AGENTS --> GLLM
  CODEGEN --> AGENTS
  GLLM --> MASK
  GLLM --> VAULT
  GLLM --> OPS
  AGENTS --> SPECM
  DRIFTM --> SPECM
  CODEGEN --> LAKE
  LANDING --> LAKE
  PROFILER --> LAKE
  OPS --> PG
  SPECM --> PACKS
  CODEGEN --> PACKS
  EVAL --> LAKE
```

### 5.4 Modules in `src/pipelineiq`

| Module | Role |
|---|---|
| `settings.py` | Runtime settings from environment variables (storage root, database host, port, name, user and password variable) |
| `credentials.py` | Loads LLM credentials from Vault KV v2 (`secret/llm`), with an explicit environment-variable fallback |
| `llm.py` | Thin client over the OpenAI v1 Responses API (Azure Foundry); extracts the first JSON object from a reply |
| `guarded_llm.py` | Wraps every LLM call: masks the prompt, protects schema identifiers, logs to `prompt_audit_log`, validates replies against a Pydantic schema |
| `masking.py` | The masking gate: Presidio recognisers for person, phone and email; custom UK postcode, street-address and titled-name recognisers; a known-entity recogniser built from the reference files; column-level policy from `pii_policy.yaml` |
| `ops_store.py` | PostgreSQL access: runs, file registry, prompt audit, agent actions, approvals |
| `landing.py` | Byte-for-byte landing with checksums and manifest comparison |
| `readers.py` | Deterministic raw readers for CSV, JSON, Parquet and Excel |
| `profiler.py` | Deterministic profile: statistics, observations, masked samples and cross-table relationships (no LLM) |
| `profile_inventory.py` | Stable per-run ids for tables (T01..) and columns (C001..) |
| `profile_signals.py` | Deterministic data-quality signals (S001..) that the Profiler agent must account for |
| `evidence.py` | Verbatim-quote checks for agent evidence |
| `rulepack.py` | Domain-neutral rule pack models and loader |
| `spec.py` | Pipeline specification models and name resolution; fixed vocabulary of transformations |
| `confidence.py` | Deterministic confidence tiers and approval requirement |
| `spec_approval.py` | Apply approve, reject or change decisions; finalise the approved spec with a content hash |
| `rescore.py` | Re-derive decision scoring of a saved spec without an LLM call |
| `table_identity.py` | Logical table identity used to pair tables across deliveries |
| `drift.py` | Deterministic schema-drift detector |
| `drift_plan.py` | Planner in drift mode: inheritance, one approval per changed table, spec version N+1 and diff |
| `equivalence.py` | Compares two runs from lake outputs only |
| `report.py` | Builds one self-contained HTML run report |
| `orchestration.py` | Helpers shared by the Airflow DAG: run a script, read stage state, evaluate the approval gate, skip rules for resume and drift |
| `runs.py` | Discover landed runs on disk |
| `agents/` | Agent base class, definition loader, and the profiler, planner, code, test, healer agents for Bronze, Silver and Gold; definitions are markdown files in `agents/definitions/` |
| `codegen/` | Contracts (the exact behaviour generated code must have), per-stage plans, the generate-test-heal loops, static checker, sandbox, platform gates, registry, lineage and reconciliation |
| `evaluation/evaluator.py` | The only module that reads a dataset's answer key |

---

## 6. End-to-end workflow

### 6.1 Summary

A run starts by landing the files and ends with an HTML report. Between them the system profiles the data, plans the cleaning, waits for a person to approve risky decisions, then builds Bronze, Silver and Gold, checking the books at each step.

### 6.2 Main workflow

```mermaid
sequenceDiagram
  autonumber
  participant U as Person
  participant S as Scripts or Airflow
  participant P as Profiler and Planner
  participant G as Gates
  participant L as Code loops
  participant R as Registry
  participant D as Lake and Ops DB
  S->>D: Land files with checksums
  S->>D: Deterministic profile
  S->>P: Profile via masking gate
  P->>D: Findings and draft spec with decisions
  S->>U: Approval requests for low-confidence decisions
  U->>D: Approve, reject or change
  U->>D: Finalise approved spec
  loop Bronze tables
    S->>L: Build table
    L->>R: Exact fingerprint match
    alt reuse
      R-->>L: Stored code, no LLM
    else generate or evolve
      L->>G: Static check, sandbox, blind tests
      G-->>L: Pass, or diagnosis to Healer (max 3)
      L->>R: Store version
    end
    L->>D: Bronze Parquet
  end
  S->>G: Reconcile Bronze with landed counts
  S->>L: Silver entities in dependency order
  L->>D: Silver and quarantine Parquet
  S->>G: Reconcile landed = Silver + quarantine
  S->>L: Gold outputs
  L->>D: Gold Parquet
  S->>G: Reconcile Gold with Silver
  S->>D: Build HTML run report
  Note over S,D: Evaluation against the answer key is a separate, development-only step
```

### 6.3 Airflow DAG

The DAG `pipelineiq` (`dags/pipelineiq_dag.py`) runs these tasks in order. Each task calls the existing script with the run id; a non-zero exit (including a red reconciliation) fails the task and stops downstream tasks.

```mermaid
flowchart LR
  A[landing_and_profile] --> B[drift_check]
  B --> C[profiler_agent]
  C --> D[planner]
  D --> E[approval_gate]
  E --> F[bronze]
  F --> G[silver]
  G --> H[gold]
  H --> I[run_report]
```

- `approval_gate` is a sensor in reschedule mode (poke every 60 seconds, 24-hour timeout). It opens only when the approved spec exists and no approval request of the run is pending, and while closed it prints the exact approval commands.
- Resume: triggering with an existing run id skips landing. If that run already has an approved spec, `drift_check`, `profiler_agent` and `planner` skip with a log message and make no LLM call; Bronze, Silver and Gold reuse stored code.
- If the draft spec was inherited by the drift stage, `profiler_agent` and `planner` also skip.
- Task parameters are named `pipelineiq_run_id` because `run_id` is reserved by Airflow; a test checks every task function against Airflow's reserved names.
- Evaluation is not in the production DAG. A separate development-only DAG, `pipelineiq_dev_evaluation`, is paused by default.

### 6.4 Drift workflow

```mermaid
flowchart TB
  N["New delivery landed and profiled"] --> Q{"Earlier approved run of the same rule pack?"}
  Q -- no --> FULL["Full planning: Profiler and Planner agents"]
  Q -- yes --> PAIR{"Every table pairs one to one by logical identity?"}
  PAIR -- no --> FULL
  PAIR -- yes --> DET["Detect findings"]
  DET --> INH["Inherit unchanged decisions"]
  INH --> NEED{"Findings touching the previous spec?"}
  NEED -- no --> FIN["Finalise spec version N+1 automatically"]
  NEED -- yes --> APP["One approval request per changed table"]
  APP --> FIN
  FIN --> LOOKUP{"Registry lookup per unit"}
  LOOKUP -- exact fingerprint --> REUSE["Reuse, 0 LLM calls"]
  LOOKUP -- parent exists --> EVO["Evolve: blind tests, heal old code, max 3"]
  EVO -- fails --> GEN["Fresh generation"]
  EVO -- passes --> REC["Reconcile"]
  GEN --> REC
  REUSE --> REC
  REC --> EQ["Optional: compare_runs equivalence check"]
```

---

## 7. Agents

### 7.1 Summary

Each agent is a markdown definition file (name, purpose, allowed tools, output model, step limit, instructions). Agents speak a plain JSON protocol: each step is either a tool call or a final answer. Tool results are size-capped, and an agent can only call the tools on its allowlist. Agents answer with ids (T01, C001, S001) and never retype names; code resolves ids to names.

### 7.2 Agent catalogue

| Agent | Purpose | Inputs | Outputs | Must not see | Validation |
|---|---|---|---|---|---|
| Profiler | Infer the role of every column and report evidenced data-quality findings | Domain brief, column inventory, deterministic signals; read-only tools over the profile (max 12 steps) | `ProfilerOutput`: column roles and findings | Unmasked personal data; raw bulk data | Every column must get a role; every signal must become a finding or be dismissed with a reason of 20+ characters; quotes checked verbatim against the source text |
| Planner | Map profiled tables onto the rule pack's logical model; propose mappings, transformations, rule bindings and decisions | Profile, findings, rule pack, domain brief; tools including rule pack sections and logical fields (max 12 steps) | `PlannerOutput` using ids only | Unmasked personal data | Spec validation (ids exist, vocabulary is fixed); code resolves names; confidence is computed by code, never stated by the agent |
| Code Generator (Bronze) | Write the loader of one source table | Bronze contract, table descriptor, masked samples (max 8 steps) | `CodeOutput` (one Python file) | Tests; answer key | Static AST check, sandbox run, tests written by another agent, landed-count oracle |
| Test Generator (Bronze) | Write pytest tests for the Bronze output | Bronze contract and landing facts | `TestOutput` | The loader code | Tests must pass on the deterministic oracle output, otherwise they are regenerated once; invalid test code is rejected before use |
| Healer (Bronze) | Repair a failing loader | Contract, descriptor, current code, diagnosis (violations or masked, capped test output) | `CodeOutput` | The tests | Re-evaluated by the same gates; at most 3 heals |
| Silver Code Generator | Write the transform of one entity | Silver contract and entity plan | `CodeOutput` | Tests; answer key | Static check, sandbox, platform gates (schema, conservation, reason codes, flags, determinism, drop-a-record mutation probe), tests |
| Silver Test Generator | Write tests for one entity | Silver contract and entity plan | `TestOutput` | The transform code | Weak tests are rejected and regenerated once |
| Silver Healer | Repair a failing transform | Contract, plan, code, diagnosis | `CodeOutput` | The tests | Same gates; same-failure-twice triggers one blind test regeneration |
| Gold Code Generator, Test Generator, Healer | Same three roles for each Gold output | Gold contract and output plan | `CodeOutput` or `TestOutput` | Code (test agent); tests (healer); answer key | Static check, sandbox, Gold platform gates (rows per key and day, slot counts, conservation against Silver, charge totals, gap rows and reasons, determinism), tests |

Reviewer role: the deterministic static checker (`codegen/static_check.py`) acts as the reviewer. It is code, not a model.

### 7.3 The generate-test-heal loop

1. Look up the registry by fingerprint. A tests-passed version is reused with no LLM call.
2. Otherwise, if a previous version of the same logical unit exists, evolve it; if not, the Code Generator writes code.
3. The Test Generator writes tests blind to the code and the tests are validated against a deterministic oracle.
4. The static checker, the sandbox and the platform gates run; any failure becomes a diagnosis for the Healer.
5. After 3 failed heals the unit fails and an approval request (`BRONZE_<table>`, `SILVER_<entity>` or `GOLD_<output>`) opens with the diagnosis. Dependent units are reported as skipped.

---

## 8. Data model

### 8.1 Ops database (PostgreSQL, database `pipelineiq_ops`)

Defined in `sql/ops_schema.sql`.

| Table | Purpose | Key columns |
|---|---|---|
| `pipeline_run` | One row per run | `run_id` (primary key), `status`, `started_at`, `finished_at`, `rule_pack` |
| `source_file_registry` | Every landed file | `run_id`, `file_name` (primary key together), `role` (source or reference), `landed_path`, `sha256`, `size_bytes`, `manifest_sha256`, `checksum_ok` |
| `prompt_audit_log` | Every masked prompt sent to an LLM | `run_id`, `agent`, `prompt_masked`, `masked_entity_counts` (JSON), `trusted_static`, `created_at` |
| `agent_action_log` | Every agent or loop action (steps, generate, heal, reuse, evolve, reconciliation, drift events) | `run_id`, `agent`, `action`, `detail` (JSON), `outcome`, `created_at` |
| `approval_request` | Human gates | `run_id`, `decision_id` (unique together), `summary`, `evidence`, `proposed`, `alternatives` (JSON), `status` (pending, approved, rejected, changed), `decided_by`, `decided_at`, `comment`, `final_choice` |

### 8.2 Lake layout (`data/lake/`, git-ignored)

| Folder | Content |
|---|---|
| `landing/run_id=<id>/` | Untouched copies of the source and reference files |
| `profile/run_id=<id>/profile.json` | Deterministic profile |
| `findings/run_id=<id>/findings.json` | Profiler agent findings |
| `spec/run_id=<id>/` | `pipeline_spec.json` (draft), `pipeline_spec.approved.json` (finalised), `spec_diff.json` in drift mode |
| `bronze/run_id=<id>/` | `T01.parquet` .. and `reconciliation.json` |
| `silver/run_id=<id>/` | One Parquet per entity and `reconciliation.json` |
| `quarantine/run_id=<id>/` | One Parquet per entity: `record_ref`, `source_table`, `reason_code`, `rule_ids`, `raw_values` |
| `gold/run_id=<id>/` | `daily_consumption`, `daily_charge`, `gap_report` Parquet and `reconciliation.json` |
| `drift/run_id=<id>/drift_report.json` | Drift findings, mode and lineage hints |
| `eval/run_id=<id>/` | Evaluation report (JSON and Markdown) |
| `report/run_id=<id>/` | `report.html` and, when produced, `equivalence.json` |
| `generated/<fingerprint>/v<N>/` | Code registry: `code.py`, `tests.py`, `meta.json` and, for evolved versions, `code.diff` |
| `debug/run_id=<id>/` | Agent transcripts |

### 8.3 Spec and registry

**Pipeline spec.** A JSON document with `run_id`, `rule_pack`, `targets`, `sources` (table, entity, column mappings, absent fields, transformations), `rule_bindings` and `decisions`. A decision has an id, kind (for example field mapping, timestamp semantics, unit handling, date format, schema drift mapping), summary, chosen option, alternatives, evidence kind and references, computed confidence tier and coverage, an approval-required flag, reasons and a status (auto accepted, pending approval, approved, changed or inherited). The approved spec carries an `approval` block with a content hash, the approvers and the finalisation time. Drift specs also carry `version` and `parent` (run, version, content hash).

Transformations use a fixed vocabulary: trim, cast number, parse datetime, shift interval, unit convert, rename variant and flag.

**Registry.** Each version is stored with its code, tests and `meta.json`: SHA-256 of code and tests, attempt number, status (generated, tests_passed or failed), parent version, kind, contract version, logical id, mode (generated or evolved), parent fingerprint, per-run use (generated, evolved or reused) and, for evolved versions, the size of the code diff. The Bronze fingerprint hashes the table's schema (format, table name, ordered column names with type hints) and the contract version, never data values. The Silver fingerprint hashes the entity plan.

---

## 9. Technology stack and tools

### 9.1 Summary

PipelineIQ is plain Python. We deliberately avoided agent frameworks and heavyweight data-quality frameworks. Versions below were read from the project's environment.

### 9.2 Table

| Tool | Version | Purpose |
|---|---|---|
| Python | 3.12.3 (project requires 3.12 or later) | Implementation language |
| Polars | 1.44.2 | DataFrame processing in generated code |
| DuckDB | 2.0.1 | Declared project dependency for analytical queries |
| PyArrow / Parquet | 25.0.1 | Parquet storage of every layer |
| openpyxl | 3.1.5 | Excel reading |
| Pydantic | 2.13.5 | Models for specs, agent outputs and rule packs |
| PyYAML | 6.0.3 | Rule packs, policies, evaluation config |
| Presidio Analyzer | 2.2.362 | PII detection in the masking gate |
| spaCy | 3.8.18 (English model `en_core_web_sm`) | Language model used by Presidio |
| Apache Airflow | 3.3.2 | Orchestration (DAG with an approval-gate sensor) |
| PostgreSQL | 16.16 | Ops database |
| psycopg2-binary | 2.9.13 | PostgreSQL driver |
| HashiCorp Vault | 2.2.2 (dev mode in local use) | Secret store for the LLM endpoint, key and model |
| hvac | 2.4.0 | Vault client |
| LLM endpoint | Azure Foundry, OpenAI v1 Responses API (`responses.create`, `output_text`) | Model calls for agents |
| openai (Python SDK) | 2.54.0 | Client library for the Responses API |
| pytest | 9.2.0 | Test suite |
| Mermaid | not a dependency | Diagram syntax used in this document and `docs/KNOWLEDGE_GRAPH.md` |

The deployment name of the model is stored in Vault together with the endpoint and key; the seed script proposes a default model name that can be overridden when seeding.

---

## 10. Security and governance

### 10.1 Summary

Secrets are never in the repository. Personal data is masked before any AI sees it, and every prompt is logged. Generated code is reviewed statically and run in a restricted subprocess. That subprocess is a safety layer, not a security boundary, and we say so plainly.

### 10.2 Secrets

- The LLM endpoint, key and model live only in Vault at path `secret/llm`. The user enters them interactively with `scripts/vault/seed_llm_secret.sh`; the key prompt is hidden and nothing is echoed or stored on disk.
- Vault runs in dev mode locally (in memory), so the secret must be re-seeded every time Vault starts. A production deployment would use a persistent Vault.
- `.env` (git-ignored) holds only local database passwords and the Vault address and token for the dev server. `.env.example` lists the variable names with placeholder values. Variable names used: `PIPELINEIQ_DB_PASSWORD`, `AIRFLOW_DB_PASSWORD`, `VAULT_ADDR`, `VAULT_TOKEN`, plus optional `PIPELINEIQ_DB_HOST`, `PIPELINEIQ_DB_PORT`, `PIPELINEIQ_DB_NAME`, `PIPELINEIQ_DB_USER`, `STORAGE_ROOT` and `PROJECT_ROOT`.
- The generated-code sandbox strips all `PIPELINEIQ_*` and `VAULT_*` variables from its environment.

### 10.3 PII masking and audit

- The masking gate replaces personal data with placeholders such as `<PERSON>` before any text reaches the LLM. Detection combines Presidio (person, phone, email), custom recognisers (UK postcode, street address, titled names), a known-entity recogniser built from the reference files, and a column-level policy that replaces whole values in sensitive columns and scans free-text columns.
- `GuardedLLM` swaps schema identifiers (file, table and column names) for opaque tokens before masking and restores them afterwards, so names reach the model intact while data values are masked. Pack-authored static text can bypass the gate through an explicit `trusted_static` path; such prompts are still logged with the flag set.
- Every prompt is stored masked in `prompt_audit_log` with entity counts. Statistical detection can miss unusual phrasing, so PII recall is measured by the evaluator, not assumed.

### 10.4 Generated-code controls

1. **Static check** (`codegen/static_check.py`): an AST reviewer that enforces an import allowlist, the required entry-point signature, and bans on dynamic execution (`eval`, `exec`, `compile`, `__import__`), reflection helpers, environment access, file writes and unsafe file reads, and dangerous SQL statements. Violations feed the Healer with line numbers.
2. **Sandbox** (`codegen/sandbox.py`): a subprocess run with a stripped environment, `python -I`, a temporary working folder, CPU, memory (8 GiB) and file-size limits, a 60-second timeout, capped output, a network-less namespace when the operating system allows it and a socket block in the runner.
3. **Platform gates and tests** decide acceptance after the above.

**Honest limit.** The sandbox is defence-in-depth, not a hard security boundary. It is not a container or chroot, and the static check is the primary gate. It must not be used to run untrusted code from untrusted sources.

### 10.5 Governance

- Human approval gates exist for low-confidence planning decisions (gate 1) and for units that fail three heals (gate 2); the record of who decided what and when is in `approval_request` and in the approved spec.
- The answer key is read only by `evaluation/evaluator.py` and `scripts/pipeline/run_evaluation.py`; a test checks that its folder name appears nowhere else in `src/`, `scripts/` or `dags/`.
- Reconciliation is deterministic code, and nothing is deleted: quarantined records keep their raw values and reasons.

### 10.6 What is and is not in git

| In git | Not in git |
|---|---|
| Source code, tests, rule packs, SQL, DAGs, scripts, docs | `.env`, `.venv`, `airflow_home/` |
| `.env.example` with placeholders | `data/lake/` (all run outputs and the code registry) |
| The synthetic dataset, including its answer-key folder | `data/demo/` (generated demo deliveries) |
| | Any secret, token or API key |

---

## 11. Testing and evaluation approach

### 11.1 Summary

We test the platform with an automated suite that uses a scripted fake LLM, so tests need no secrets and no network. Separately, an evaluator compares a real run's outputs with an answer key that no generation code can read.

### 11.2 Test suite

- About 34 test modules under `tests/`, collected as 476 tests (475 passed, 1 skipped in the verified run). The skipped test is the PostgreSQL integration test, which skips when the database is unreachable.
- A scripted fake LLM returns canned replies, so the generate-test-heal loops, blindness rules, evolution and fallback, approvals and the drift planner are tested deterministically.
- Specific guarantees tested: Test Generator prompts never contain generated code; heal limits and same-failure retests; the registry reuses code with zero LLM calls; evolution from a parent and fallback to fresh generation; one approval per changed table; identical deliveries produce zero findings and zero approvals; the DAG imports with stages in order and never uses Airflow-reserved parameter names; the report totals equal the reconciliation files.
- **Neutrality proof.** A scan fails if `src/` contains domain words, and a minimal telecom rule pack (`tests/fixtures/rulepacks/telecom_min`) runs through profiling, Silver, Gold and drift with no change to `src/`.

### 11.3 Evaluation

`scripts/pipeline/run_evaluation.py` calls the evaluator, which compares a run with the dataset's answer key (record-level classification and primary reason, values, timestamps, flags, PII spans that remain in outputs, and the Gold daily values, charges and gap reasons). Dataset-specific names live in `config/evaluation/<dataset>.yaml`. The evaluator is the only reader of the key and is never imported by generation code. It writes `evaluation.json` and `evaluation.md` into the lake. The evaluation is outside the production DAG.

### 11.4 Equivalence check

`scripts/pipeline/compare_runs.py <baseline> <candidate>` compares two runs of the same data under different schemas using only lake outputs: Silver (same records, equal values with float tolerance 1e-9, equal flags), quarantine (same records, primary reason and rules), Gold (equal within 1e-6) and Bronze (row counts and record references only). It reports Silver columns that exist only in the candidate and columns dropped on purpose with their logged reason, and prints EQUIVALENT or DIFFERENT.

---

## 12. Results

All figures below come from the run reconciliation files, the evaluation report, the equivalence file and the verified project figures supplied for this document.

### 12.1 Reconciliation

Landed 19,451 = Bronze 19,451 = Silver 18,511 + quarantine 940, across 9 source tables.

### 12.2 Quarantine reasons (940 records, 12 reason codes)

| Reason code | Records |
|---|---|
| MISSING_VALUE | 718 |
| DUP_EXACT | 108 |
| ORPHAN_METER | 30 |
| DUP_CONFLICT | 20 |
| BAD_TIMESTAMP | 13 |
| NEG_CONSUMPTION | 13 |
| OUTLIER_SPIKE | 13 |
| RETIRED_METER_READING | 10 |
| VOLTAGE_OUT_OF_RANGE | 10 |
| INVALID_TARIFF_CODE | 2 |
| REGISTER_DECREASE | 2 |
| UNKNOWN_CUSTOMER | 1 |
| **Total** | **940** |

### 12.3 Accuracy against the answer key

| Check | Result |
|---|---|
| Record classification (Silver or quarantine, with primary reason) | 19,451 of 19,451 |
| PII spans leaked | 0 of 200 |
| Flags | All four flags exact (DATE_PARSED 3, PII_MASKED 14, SCHEMA_MAPPED 48, UNIT_CONVERTED 48) |
| Gold daily kWh | 200 of 200 |
| Gold daily charge | 185 of 185 |
| Silver energy conserved in Gold | 2,197.745 kWh |
| Gap report slots | 9,600 expected = 8,900 present + 700 missing |
| Gap-reason accuracy | 98.1% (687 of 700); 13 left UNEXPLAINED on purpose |

The 13 unexplained slots belong to readings whose timestamp is invalid, so they cannot be placed on the time grid; the system reports them as UNEXPLAINED instead of guessing.

### 12.4 Decisions

27 planning decisions in total: 8 needed approval and were all approved, and 19 were auto-accepted.

### 12.5 Generation cost and reuse

| Item | Result |
|---|---|
| One-time Bronze generation | 76.7k tokens, 20 LLM calls |
| One-time Gold generation | 75.5k tokens, 9 LLM calls |
| Re-run of generated stages | 0 LLM calls |
| Airflow resume run | 9 of 9 tasks green, 0 LLM calls |

There are 20 generated code units: 9 Bronze, 8 Silver and 3 Gold.

### 12.6 Schema drift run

| Item | Result |
|---|---|
| Findings | 2 column renames detected (scores 0.905 and 0.892) and 1 added column |
| Approvals | 1 |
| Code units evolved | 2 of 20 |
| Decisions inherited | 27 |
| Equivalence with the original run | EQUIVALENT, 0 differences across 28 layer/entity rows |
| Extra column | `Quality` dropped from Silver on purpose, kept in Bronze, with a logged reason |

### 12.7 Tests

475 passed, 1 skipped.

---

## 13. Limitations and risks

- **One synthetic dataset.** Results are demonstrated on a single synthetic dataset with injected problems, not on real client data.
- **Second rule pack is a fixture.** The telecom pack proves engine neutrality in tests; there is no full telecom demonstration yet.
- **Sandbox caveat.** The sandbox is defence-in-depth, not a hard boundary (no container or chroot).
- **13 unexplained gaps.** Readings with invalid timestamps cannot be placed on the grid, so the gap-reason accuracy is 98.1%, not 100%.
- **Vault in dev mode locally.** The secret is held in memory and must be re-seeded at each Vault start.
- **Statistical PII detection** can miss unusual phrasing; the evaluator measured 0 leaks on this dataset, which is not a guarantee in general.
- **Drift mode assumptions.** Drift mode requires every table to pair one-to-one with the previous approved run (otherwise full planning runs). Rename scoring weights and thresholds (0.8 value pattern, 0.2 name, minimum 0.6, strong at 0.85) are our design choices and should be tuned on more data. A "change" decision on a drift request records the choice but does not rewrite the spec.
- **Gold plans** are built from the rule pack only and are not drift-aware.
- **Approvals are manual by design**; the gate waits for a person.
- **Reader assumption.** One raw reader (the AMI JSON reader) hard-codes the shape of that JSON; it is excluded from the domain-word test.

---

## 14. Future work

- Run on real, permitted data and measure PII recall and accuracy there.
- Build the full telecom demonstration with its own dataset.
- Make approvals smoother (a simple review interface in place of command-line approval).
- A persistent reconciliation ledger table and a review interface (planned in the project roadmap).
- Persistent Vault for production use, and a stronger isolation layer (for example containers) for generated-code execution.
- Tune drift thresholds on more deliveries and extend drift awareness to Gold plans.

---

## 15. How to run it

### 15.1 Prerequisites

Linux or WSL2, Python 3.12 or later, PostgreSQL 16, HashiCorp Vault, and an LLM endpoint compatible with the OpenAI v1 Responses API. Airflow 3.3.2 is only needed for the DAG.

### 15.2 Setup

```bash
git clone <repository-url> pipelineiq
cd pipelineiq
python -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
python -m spacy download en_core_web_sm
cp .env.example .env     # edit the local values; .env is git-ignored
```

`.env` needs these variable names (set local values yourself, never commit them): `PIPELINEIQ_DB_PASSWORD`, `AIRFLOW_DB_PASSWORD`, `VAULT_ADDR`, `VAULT_TOKEN`.

Create the PostgreSQL database `pipelineiq_ops` with role `svc_pipelineiq`, and (for Airflow) the database `airflow_metadata` with role `svc_airflow`. Then:

```bash
sudo service postgresql start
source scripts/env.sh
python scripts/ops/init_ops_db.py
```

Start Vault in dev mode in one terminal and leave it running:

```bash
source scripts/env.sh
vault server -dev -dev-root-token-id="$VAULT_TOKEN" -dev-listen-address=127.0.0.1:8200
```

In a second terminal, store the LLM secret. The script asks for the endpoint, the API key (hidden) and the model; repeat it every time Vault restarts:

```bash
source scripts/env.sh
scripts/vault/seed_llm_secret.sh
```

### 15.3 One run, stage by stage

Replace `RUN` with the run id printed by the first command (for example `RUN=run_YYYYMMDDTHHMMSSZ`).

```bash
python scripts/pipeline/run_landing_and_profile.py      # land the demo dataset and profile it (no LLM)
python scripts/pipeline/run_profiler_agent.py $RUN      # LLM
python scripts/pipeline/run_planner.py $RUN             # LLM
python scripts/pipeline/approvals.py list --run $RUN --status pending
python scripts/pipeline/approvals.py show ID            # review each request
python scripts/pipeline/approvals.py approve ID
python scripts/pipeline/approvals.py finalize $RUN
python scripts/pipeline/run_bronze.py $RUN              # LLM only for units not in the registry
python scripts/pipeline/run_silver.py $RUN
python scripts/pipeline/run_gold.py $RUN
python scripts/pipeline/build_run_report.py $RUN
python scripts/pipeline/run_evaluation.py $RUN          # optional, development only
```

Here `ID` is the approval number printed by `list`. Running the Bronze, Silver and Gold scripts again makes zero LLM calls.

### 15.4 Schema drift demonstration

```bash
python scripts/demo/make_drift_delivery.py $RUN
python scripts/pipeline/run_landing_and_profile.py data/demo/drift_delivery
python scripts/pipeline/run_drift.py $NEWRUN            # prints findings and the exact approval commands
python scripts/pipeline/approvals.py finalize $NEWRUN   # after approving the one request
python scripts/pipeline/run_bronze.py $NEWRUN
python scripts/pipeline/run_silver.py $NEWRUN
python scripts/pipeline/run_gold.py $NEWRUN
python scripts/pipeline/compare_runs.py $RUN $NEWRUN
python scripts/pipeline/build_run_report.py $NEWRUN
```

`$NEWRUN` is the run id printed by the landing step for the drifted delivery.

### 15.5 Airflow

```bash
source scripts/env.sh
airflow standalone                              # terminal 1
# terminal 2:
source scripts/env.sh
airflow dags unpause pipelineiq
airflow dags trigger pipelineiq                 # new run
airflow dags trigger pipelineiq --conf '{"run_id": "RUN_ID_OF_AN_EXISTING_RUN"}'   # resume
```

### 15.6 Tests

```bash
source scripts/env.sh
pytest -q
```

### 15.7 Viewing the report

The report is one self-contained HTML file at `data/lake/report/run_id=<id>/report.html`. Open it in a browser (on WSL: `explorer.exe "$(wslpath -w data/lake/report/run_id=<id>/report.html)"`). It shows the run summary and sources, tokens per stage, generated-code versions, reconciliation, quarantine counts with masked examples, flags, human decisions, data quality, and (when present) the schema-drift and equivalence sections.

---

## 16. Repository map

```text
.
├── README.md                    Entry point: pitch, results, how to run
├── pyproject.toml               Package metadata and dependencies
├── .env.example                 Variable names with placeholder values
├── config/evaluation/           Dataset-specific evaluator settings
├── dags/                        Airflow DAGs (production DAG; development-only evaluation DAG)
├── docs/                        This document, project state, knowledge graph, context notes
├── rulepacks/
│   └── utilities_smart_meter/   Domain pack: rule_pack.yaml, pii_policy.yaml, domain_brief.md
├── scripts/
│   ├── env.sh                   Loads the environment in every terminal
│   ├── pipeline/                One script per stage, approvals, report, drift, evaluation, comparison
│   ├── ops/                     Initialise the ops database
│   ├── vault/                   Interactive LLM secret seeding
│   ├── llm/                     LLM connection smoke test
│   ├── demo/                    Drift demo delivery generator
│   └── dev/                     Knowledge-graph renderer
├── sql/                         ops_schema.sql
├── src/pipelineiq/
│   ├── agents/                  Agent base, definitions (markdown) and agent classes
│   ├── codegen/                 Contracts, loops, sandbox, static check, gates, registry
│   ├── evaluation/              Evaluator (the only reader of the answer key)
│   └── *.py                     Landing, profiling, masking, spec, drift, report, orchestration
├── tests/                       Unit and integration tests; telecom fixture proving neutrality
└── data/
    ├── synthetic/               The synthetic demonstration dataset
    ├── demo/                    Generated drift deliveries (git-ignored)
    └── lake/                    Run outputs and code registry (git-ignored)
```

---

## 17. Glossary

| Term | Plain meaning |
|---|---|
| Agent | A software worker driven by an AI model, with one narrow job and a short list of allowed tools |
| LLM | Large language model, the AI model behind the agents |
| Gate | An automated check that must pass before work continues |
| Static check | Reading code without running it to find forbidden or unsafe constructs |
| Sandbox | A restricted environment in which generated code is run |
| Landing | Copying source files unchanged into a run folder with checksums |
| Bronze / Silver / Gold | Layers of data: raw copy, validated records, business summaries |
| Quarantine | A holding area for records that failed a rule; each carries a reason code |
| Reason code | A short label that says why a record was set aside |
| Flag | A marker on a kept record saying it was changed or is noteworthy |
| Reconciliation | Proving that the numbers add up: nothing lost, nothing invented |
| Profile | Statistics and observations about each column of each file |
| Spec | The approved plan of how each source maps to the business model and how it is cleaned |
| Rule pack | A plain file of business rules, terms, reason codes and Gold definitions for one industry |
| Fingerprint | A short hash of a table's structure, used to find reusable code |
| Registry | The store of generated code versions with their tests and metadata |
| Heal | An agent's repair attempt after code failed its checks |
| Evolve | Reusing and patching the previous version of generated code after a schema change |
| Drift | A change in the structure of a data feed between deliveries |
| Masking | Replacing personal data with placeholders such as `<PERSON>` |
| PII | Personally identifiable information, for example names, addresses, phones, emails |
| Answer key | A separate file of correct answers used only to grade the system |
| Parquet | A compact column-oriented file format used by data teams |
| DAG | A directed acyclic graph, here an Airflow workflow of ordered tasks |
| Vault | A tool for storing secrets so they never sit in code or config files |
| Token | A unit of text counted by an AI service for billing and limits |

---

## 18. Items to confirm

These statements are not derivable from the repository alone and should be confirmed before the document is circulated:

1. The token and call counts for one-time generation (Bronze 76.7k tokens in 20 calls, Gold 75.5k tokens in 9 calls) were supplied as verified project figures; the repository stores the underlying action logs in the ops database, not in committed files.
2. The test count (475 passed, 1 skipped) was supplied as the verified run result; `pytest --collect-only` in the repository collects 476 tests, which is consistent with it.
3. The exact name of the model deployment in use is held in Vault and is deliberately not recorded here.
4. DuckDB is a declared dependency in `pyproject.toml`; this document does not claim a specific stage that relies on it.
5. The Silver stage count of 8 entities and Gold count of 3 outputs come from the utilities rule pack; the 9 Bronze tables come from the demonstration run's reconciliation files.
6. The hidden status of the answer key means that generation code cannot read it. The synthetic dataset's answer-key folder is, however, committed in the repository, as the evaluation needs it to be reproduced.
