# PipelineIQ - project state (last updated 2026-12-11, verified against repo)

## Owner and context
- Poojitha Dolai, Software Engineer Trainee at Techwave (Hyderabad). Hackathon: Nalora Forge AI Hackathon, Theme 1 (Accelerators for Client Use Cases), Agentic + Data Engineering. Use case: Utilities smart-meter data.
- Preferences: accuracy over cost; avoid overengineering; professional production-style names; wants step-by-step commands. Limited LLM-assistant credits (GitHub Copilot credits ran out in the middle of Step 4, work continues with Claude).
- Environment: WSL2 Ubuntu 24.04 on Windows, Python 3.12, venv `~/pipelineiq/.venv`, VS Code connected to WSL. Free-plan Claude chat sessions in the cloud cannot reach her files; she moves files by zip or paste.

## Step status
| Step | Content | Status | Evidence |
|---|---|---|---|
| 0 | Synthetic dataset toolkit (4 sources, reference data, answer key) | Done | 12/12 verifier checks, 19,451 records |
| 1 | settings, Vault credentials, LLM client (Responses API), readers (4 formats) | Done | 19 tests; live LLM test passed |
| 2 | ops store (Postgres), landing (checksums), deterministic profiler, masking gate | Done | 44 tests; 7 files landed, checksums match |
| 3 | GuardedLLM, Agent base, Profiler agent, rule pack format, generality refactor, telecom fixture | Done | 91 tests |
| 3b | Agent definitions as markdown, tool loop with JSON protocol | Done | 112 tests |
| 3c | Deterministic signals (S001..) with accounting rule | Done | 122 tests |
| 3d | Column/table ids (C001/T01), size-capped tools, debug transcript, max_steps 12 | Done | 127 passed, 1 skipped. Real run: 8 steps, 69.7k tokens, 58/58 roles, 30 findings, 24 signals dismissed |
| 4 | Planner agent, pipeline spec, deterministic confidence, approval gate | Built, awaiting first real LLM run | 188 passed, 1 skipped after Steps 4b-4d (scripted fake LLM, telecom plan end to end, Postgres approval test). Real run not yet done: user runs `run_planner.py` and reviews decisions BEFORE approving |
| 5 | Generate-test-heal loop: Code Generator, Test Generator, Reviewer, sandbox, Self-Healing; Bronze first | Built (5a infrastructure, 5b Bronze orchestration + reconciliation); 264 passed, 1 skipped with a fake LLM. First real run pending (user runs `run_bronze.py`) | |
| 6 | Silver + Quarantine, Ledger, evaluator vs answer key, Gold, Airflow DAG, Streamlit UI, second rule pack proof | Pending | |

## Architecture in one paragraph
Landing copies source files untouched with sha256 and registers them. A deterministic profiler writes `profile.json` (statistics, observations, masked samples, cross-table relationships). The Profiler agent (tool loop over the profile, answers by ids) assigns a role to every column and reports findings, accounting for every deterministic signal. The Planner (Step 4, built) turns profile + findings + rule pack into a pipeline spec; low-confidence decisions need human approval. Code agents (Step 5) generate Bronze/Silver/Gold code, tests are generated separately, a sandbox reviewer runs them, a self-healing agent patches failures (max 3 tries). Generated code then runs deterministically on full data; the ledger must balance; the evaluator scores the output against the answer key, which no agent sees.

## Key decisions and why
- Trusted static text (Step 4d): pack-authored blocks (domain brief; the rule pack summary built by `pack_summary`) bypass the masking gate via `GuardedLLM.complete(trusted_static=...)` (agents declare them in `Agent.trusted_static`). They are swapped for placeholders before masking and restored after; the prompt is still logged in `prompt_audit_log` with `trusted_static=true`. Profile data, tool results and samples stay masked. Reason: Presidio turned words like a file type into <PERSON>, the model quoted the masked text and quote validation failed. Date formats are also protected as identifiers.
- Masking is deterministic code (Presidio + customer-master known entities + column policy), never an agent: an agent would have to see PII first.
- Agents use a plain JSON tool protocol (`{"action":"tool"...}` / `{"action":"final"...}`), not provider function-calling, because support on gpt-6-luna is unverified. No `json_object` response format either.
- Agents answer with ids (T##, C###, S###) and never retype names; code resolves ids to names. Reason: a retyped column name failed a real run.
- Signals + accounting: code detects data-quality signals; the agent must turn each into a finding or dismiss it with a reason of 20+ characters. Reason: the tool-using agent silently dropped missing_values and an invalid reference code.
- Compaction: only the last 4 tool observations stay in full. Large tool results are capped with a truncation marker.
- Human gates: approval for low-confidence spec decisions (gate 1) and for failed or rule-changing fixes (gate 2). Confidence is computed by code, never reported by the LLM.
- Vault runs in dev mode (in-memory): the secret must be re-seeded every time Vault starts. Production would use a persistent Vault.
- Postgres `pipelineiq_ops` holds run log, file registry, prompt audit, agent action log (and later approvals, ledger, quarantine index); layer data lives as Parquet/JSON files under `STORAGE_ROOT` (`data/lake/`).

## Dataset essentials (see docs/PROJECT_CONTEXT.md section 7 for everything)
20 meters x 480 half-hours (2013-03-27..04-05), tariff change 2013-04-01. 19,451 landed = 18,511 silver + 940 quarantine. Quarantine: MISSING_VALUE 718, DUP_EXACT 108, ORPHAN_METER 30, DUP_CONFLICT 20, BAD_TIMESTAMP 13, NEG_CONSUMPTION 13, OUTLIER_SPIKE 13, RETIRED_METER_READING 10, VOLTAGE_OUT_OF_RANGE 10, REGISTER_DECREASE 2, INVALID_TARIFF_CODE 2, UNKNOWN_CUSTOMER 1. Corrective flags: UNIT_CONVERTED 48, SCHEMA_MAPPED 48, DATE_PARSED 3, PII_MASKED 14. MDM CSV timestamps mark interval END (shift back 30 min); AMI JSON and voltage mark interval START; one JSON batch is in Wh; 48 JSON readings use drifted field names (ts/value vs timestamp/kwh).

## Step 4 design notes
- Planner answers with ids (`PlannerOutput`: sources per table, rule_bindings, decisions). `validate_plan` (planner_agent.py) rejects unknown ids/fields, unmapped fields not declared absent, unbound pack rules, undetected datetime formats, bad shift multiples, unit_convert without a declared unit or inferred decision, wrong decision kinds, unverifiable evidence (quotes checked against brief + rule pack text, `value:<id>=<text>` checked against the profile).
- `confidence.py` tier = min(evidence tier, coverage tier, competing-alternatives tier, undeclared cap for timestamp/unit). Approval needed when tier is in `approval_tiers` or kind is in `always_require_when_not_declared` and not declared in data.
- Approval flow: `run_planner.py` saves `spec/run_id=<id>/pipeline_spec.json` and opens `approval_request` rows; `approvals.py list|show|approve|reject|change|finalize`; `finalize_spec` (spec_approval.py) writes `pipeline_spec.approved.json` with content hash and approvers only when no required decision is pending/rejected. Re-planning refreshes pending requests, never decided ones.
- A `change` records the chosen alternative text in the decision; it does NOT rewrite transformations. If a changed choice affects a transformation, re-run the planner.

- Step 4b (after the first real run): profiler detects abbreviated-month dates (`%d-%b-%Y [%H:%M[:%S]]`, also `/` and space separators); planner validation requires a timestamp_semantics decision for every mapped event_timestamp field and a unit_handling decision for every mapped unit field, and forces `declared_in_data` evidence (citing the column id and a real value) when the table has a low-cardinality column naming interval start/end or a unit column; confidence ignores "leave as is / do nothing" alternatives, and a declared_in_data decision with full (or unmeasurable) coverage is always HIGH; several parse formats of one column add up in coverage. `scripts/pipeline/show_spec.py [run_id] [--approved]` prints sources, mappings, transformations, bindings and decisions with names.

- Step 4c (robustness after a failed real run): code does the bookkeeping. Transformations carry no decision ids; `spec.linked_decision` links a transformation to the first decision of the matching kind (parse_datetime: date_format, shift_interval: timestamp_semantics, unit_convert: unit_handling, rename_variant: schema_drift_mapping) whose evidence_refs cite the transformation's column (or unit_source / canonical column). `absent_fields` is filled by code (`effective_absent`): optional pack fields, or fields with no unmapped column of a matching profiler role. Pack: `optional: true` on a field and pack-level `default_unit` (utilities: declared_unit optional, default kWh); a source whose unit field is absent needs a unit_handling decision citing its table id, evidence_kind stated_in_domain_brief and a verbatim pack quote (approval by policy). Validation errors are prescriptive (name the id/field and what to add). `Agent.max_retries` (planner: 2); retries stop early when the new problem list is not shorter. The goal now carries roles, detected formats, values of tiny code columns, findings, signals, relationships, optional fields and the default unit; the Planner should finish in 1-3 steps.
- Timestamp-basis detection (`_basis_columns`) is a heuristic: a column with at most 5 distinct values, all containing start/end/begin(ning)/ending as separate words (interval_start counts).

- Step 4d: quote evidence is normalised (surrounding quote marks stripped, whitespace collapsed, case-insensitive) and may come from the domain brief, rule_pack.yaml or the exact pack summary shown in the goal. `run_planner.py` and `show_spec.py` default to the latest LANDED run and never fall back to an older one (no findings -> "run scripts/pipeline/run_profiler_agent.py first"); show_spec prints the run it shows. `scripts/pipeline/run_through_plan.py` runs landing+profile, Profiler, Planner for a new run with per-stage token usage and stops at the first failure. Tool results (including `get_rule_pack_section`) are still masked; the domain brief is no longer served by that tool.

## Step 5 design notes (Bronze generate-test-heal)
- `codegen/contract.py` holds the Bronze contract text (shared by the three agents, sent as trusted static text). `codegen/registry.py` stores `generated/<fingerprint>/v<N>/{code.py,tests.py,meta.json}`; fingerprint = hash of the table's profile SCHEMA (format, table name, column names + type hints, structure key sets, contract version), no values and no file name. Reuse requires status tests_passed and matching sha256 of code and tests.
- `codegen/static_check.py` (AST reviewer: allowed imports, no eval/exec/os/sys/network/dunder/getattr, open() only of `source_path` for reading, no writes, no literal paths, exact `load_bronze` signature) -> violations with line numbers feed the healer. `codegen/sandbox.py` runs loader and pytest in a subprocess (`python -I`, stripped env, temp cwd, CPU/memory/file limits, 60 s timeout, output cap, `unshare -rn` network namespace when available + socket block in `_runner.py`). It is defence in depth, not a security boundary.
- `codegen/landed.py`: landed facts (row count, locators, record refs, raw columns, deterministic 25-row raw sample) come from the deterministic readers (`readers.read_source`), the independent oracle. The landing registry in Postgres has no row counts, so facts are computed from the landed files. Generated tests are first run against the oracle Bronze table (`oracle_bronze`); tests that fail there are regenerated once, then the table is stopped.
- `codegen/bronze_loop.py` `run_table`: generate code -> generate tests -> static check -> sandbox loader -> sandbox tests -> heal (max 3) -> approval_request `BRONZE_<T##>` (gate 2, summary "bronze_generation_failed"). A registry hit re-runs the stored code and tests with NO LLM (the GuardedLLM is created lazily). The tested candidate Parquet is the Bronze output.
- Agents (`agents/codegen_agents.py`): CodeGenerator (sees contract, table descriptor, profile tools; never tests), TestGenerator (sees contract + landing facts without values; never code), Healer (code + diagnosis only; returns code only, cannot edit tests). Healer code is protected as identifiers, not trusted, so masking still applies to test output.

- 5b: `codegen/bronze.py` `run_bronze` requires `pipeline_spec.approved.json` of THAT run (content hash re-checked; a draft alone or an older run's spec is refused), runs `run_table` per spec table, then `reconcile` (Bronze rows == landed rows == profile rows per table, record_ref sets equal and unique, totals equal) and writes `bronze/run_id=<id>/reconciliation.json`; `require_reconciled` fails loudly (exit code 1). A failed table keeps its approval_request (`BRONZE_T##`) and the run is "incomplete"; Silver must not start. A second invocation reuses the registry and makes zero LLM calls (the GuardedLLM, Vault and masking gate are created lazily).
- Contract checked on the real landed data (no LLM): a hand-written flattening loader for the JSON readings/events tables reproduced the deterministic reader's Bronze exactly through the sandbox.

## How to run Step 5 (WSL, from `~/pipelineiq`)
1. `sudo service postgresql start`; Terminal 1: Vault dev server as in the runbook; Terminal 2: `source scripts/env.sh`, `scripts/vault/seed_llm_secret.sh`.
2. `python scripts/ops/init_ops_db.py` (schema already includes approval_request and prompt_audit_log.trusted_static).
3. Run `python scripts/pipeline/run_through_plan.py` (or reuse a landed run) then `python scripts/pipeline/show_spec.py`, `python scripts/pipeline/approvals.py list --status pending`, approve, `python scripts/pipeline/approvals.py finalize <run_id>`.
4. `python scripts/pipeline/run_bronze.py <run_id>` (real LLM for tables without a stored loader). Re-run it: zero LLM calls, same Bronze.
5. Output: `data/lake/bronze/run_id=<id>/T##.parquet` + `reconciliation.json`; generated code under `data/lake/generated/<fingerprint>/v<N>/`. If a table fails 3 heals: `approvals.py list --status pending` shows `BRONZE_T##` with the diagnosis; `data/lake/debug/run_id=<id>/` holds agent transcripts.

## Known gaps and limitations
- `readers.py` `read_ami_json` hardcodes the AMI JSON shape (batches/readings/events). It is excluded from the domain-word test. Step 5 generated loaders are meant to replace per-source loader logic.
- Step 4 (incl. items 0 and 0b) is not yet verified with a real LLM run. Expected: MDM CSV timestamp (END, shift -30 min) is an approval-required timestamp_semantics decision; the Wh batch is a declared unit and HIGH.
- Step 5 limits: the sandbox is not a hard security boundary (no chroot); the Gate-2 approval for a failed Bronze table is recorded but nothing consumes its decision yet (retry after approval is manual: fix, delete the failed registry version or re-run); tests and the reconciliation oracle rely on `readers.read_source` (incl. the hard-coded JSON reader) until a generic structure-driven oracle replaces it; Bronze `load_ts` is a string.
- Nested JSON fields without a column id (e.g. batch `unit`) can only be cited as `value:T##=text`; the Planner may find unit_convert's `unit_source` awkward there (then it must mark the decision inferred).
- Masking over-masks some harmless words (e.g. "Meter" at the start of a note); safe direction, low priority.
- The profile stage measures no PII recall; the evaluator will later score masking against `pii_ground_truth.csv`.
- Gold charge on incomplete days is computed on available intervals; the scorecard must show completeness.

## Runbook (WSL, from `~/pipelineiq`)
- Terminal 1 (leave running): `source scripts/env.sh` then `vault server -dev -dev-root-token-id="$VAULT_TOKEN" -dev-listen-address=127.0.0.1:8200`. If port 8200 is already in use, a Vault is already running: reuse it.
- Terminal 2: `sudo service postgresql start` (background service, no terminal needed), `source scripts/env.sh`, `scripts/vault/seed_llm_secret.sh` (asks for endpoint, key, model; endpoint is the Foundry resource URL without /openai/v1), then run scripts.
- Tests: `source scripts/env.sh && pytest -q` (the Postgres integration test skips if the DB is unreachable).
- Pipeline scripts: `python scripts/ops/init_ops_db.py`, `python scripts/pipeline/run_landing_and_profile.py`, `python scripts/pipeline/run_profiler_agent.py` (real LLM; about 70k tokens), `python scripts/pipeline/run_planner.py` (real LLM), `python scripts/pipeline/run_through_plan.py` (new run: landing, profile, Profiler, Planner; real LLM), `python scripts/pipeline/show_spec.py`, `python scripts/pipeline/approvals.py list --status pending`.
- Do not use placeholder commands like `vault kv put ... <endpoint>`; Copilot printed those and they fail.
- Zone.Identifier files appear when dragging files from Windows into WSL; delete with `find ~/pipelineiq -name "*Zone.Identifier" -delete`.

## Open items
- Git history: a commit "Step 3b-3d ..." should exist; `.env`, `.venv`, `data/lake`, `airflow_home` must stay out of git.
- Airflow 3.3.2 is installed but no DAG exists yet; keep it stopped until Step 6 (memory).
