# PipelineIQ - project state (last updated 2026-12-13, verified against repo)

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
| 6 | Silver + quarantine (generate-test-heal per entity), plus backlog fixes | Built (6a policy and flag semantics, 6b Silver infrastructure, 6c Silver loop and reconciliation, 6d date handling and loop hardening); 345 passed, 1 skipped with a fake LLM. Real runs: customer, meter_event, manual_read passed; meter_registry and tariff failed 3 heals (root cause fixed in 6d); re-run pending | |
| 7 | Evaluator vs answer key (record level) + diagnosis of the remaining differences | Built; general fixes in pack, contract, masking; 3 entities to regenerate (user runs `run_silver.py`) | `run_20261211T103216Z`: label accuracy 0.999897 (2 of 19,451), values 100%, timestamps 100%, 0 PII leaks |
| 8 | Gold: daily consumption, daily charge, gap report (declared in the pack, generate-test-heal, evaluator extension) | Built: 8a definitions, 8b Gold loop and run_gold.py (fake LLM); 8c evaluator extension | first real run pending (user runs `run_gold.py`) |
| 9 | Ledger, Airflow DAG, Streamlit UI, second rule pack proof | Pending | |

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

## Step 6a: approval scope, flag semantics, precedence
- Rule-pack-driven approval scope: `LogicalField.interval: true` marks interval timestamps (utilities: meter_reading.interval_start, voltage_reading.interval_start); `approval_policy.interval_only_kinds: [timestamp_semantics]` limits that decision kind to interval timestamps (a cited column feeding an interval field, or carrying a shift_interval). Point-in-time timestamp decisions are auto-accepted and logged (`auto_accepted_decisions` / `auto_accepted_decision`). `rescore_spec.py` re-derives tiers and approvals from the stored decisions with no LLM (run on run_20261211T103216Z: D04, D06, D07, D10, D11, D12 became auto; D03, D05, D08, D09, D23, D25, D26, D27 stay required and are all approved; approved spec rewritten).
- Flag semantics live once in the rule pack vocabulary: every FLAG reason code carries `flag_condition` (source_name_mapped, conversion_applied, non_default_date_format, masking_changed_value; texts in `rulepack.FLAG_SEMANTICS`), PII_MASKED also `flag_roles: [free_text]`. Pack-level `quarantine_precedence` orders primary reasons (`RulePack.precedence()`); the utilities order is structural problems, value validity, references, duplicates (an assumption, see the Step 6 notes). `spec.ORDER_OF_OPERATIONS` / `STAGE_ORDER`: schema map -> trim/cast -> unit conversion -> timestamp parse/shift -> rule evaluation on canonical values.

- Masking robustness fix (found as a flaky test): identifier placeholders were numbered by set order (hash-seed dependent) and the NER could mistake a placeholder for a name, silently masking an identifier. `GuardedLLM.mask` now orders deterministically, retries with another placeholder style (IDENT, QXZ, ZZID) when a placeholder did not survive, and passes `keep=` to `MaskingGate.mask_text`, which drops or trims NER detections that cover only platform placeholders (real data next to a placeholder is still masked).

## Step 6 design notes (Silver generate-test-heal)
- One generated transform PER ENTITY: `transform_silver(inputs, refs, plan, ctx) -> {"silver": Table, "quarantine": Table}` (contract text in `codegen/silver_contract.py`, sent as trusted static text together with the plan). Entities run in dependency order (rule `ref_entity`): reference rules use the VALIDATED Silver table of the referenced entity (assumption: a meter whose registry row was quarantined is an orphan meter), passed in `refs` at run time; the code never reads a path (silver static-check mode bans open/Path/read_*).
- `codegen/silver_plan.py` builds the per-entity plan by code from the approved spec + rule pack + profile (schema and statistics, no values): per source and field `read_from` (canonical column first, drifted alternates after), `trim`, `parse.formats` + `default_format` (most frequent in the profile), `shift_minutes`, `unit_convert` (unit column, factor, from/to unit from the pack convention that declares `from_unit`/`to_unit`), the flags that apply with the columns they depend on, bound rules, referenced fields, reason-code vocabulary, precedence, output schema. A PlanError is raised for a spec that contradicts the pack (rule referencing an entity no source feeds, cycle, unit_convert without units). Registry fingerprint = hash of the plan without file or table names.
- Order of operations (contract): schema map -> trim/cast -> unit conversion -> timestamp parse/shift -> rules on canonical values. Types always applied from the logical field type (number, integer, boolean, date, timestamp UTC); empty text is null; uncastable text becomes null.
- Rule semantics (one text per rule type in `RULE_SEMANTICS`): range bounds inclusive; null never fires range/allowed_values/window; not_null fires on null; reference fires on null or missing; validity window start inclusive, end exclusive, null end open, silent when no reference row matches; monotonic compared with the immediately preceding record by `order_by` then `_seq`; duplicate keep_first keeps the lowest `_seq` and fires on later IDENTICAL copies, quarantine_all_on_conflict fires on every copy of a non-identical group, and duplicates are evaluated over all records regardless of other rules. ONE primary `reason_code` by `RulePack.precedence()`, all fired `rule_ids` listed in plan rule order.
- Flags (`flags` list on silver rows): sorted distinct FLAG codes whose pack-defined condition holds (see 6a). PII: the platform pre-step `codegen/silver_prepare.py` masks `personal_data` (whole value, `<MASKED>` if the PII policy has no rule for the column) and `free_text` columns with the MaskingGate BEFORE the transform runs, adds `_seq` and `_masked__<CODE>` booleans; PII_MASKED is raised only for roles in the code's `flag_roles` (free_text), so personal data is masked without a flag. Silver and quarantine therefore never hold unmasked PII.
- Deterministic gates on every candidate (`codegen/silver_gates.py`): output schema vs plan, conservation (every input `record_ref` in silver XOR quarantine exactly once, correct `source_table`), quarantine reason code in the pack vocabulary and equal to the precedence winner, rule ids valid and ordered, flags in the pack vocabulary and listed for the record's source, determinism (second sandbox run identical). Then the generated tests run. After they pass, a mutation check drops one output record: tests that still pass are rejected and regenerated once, then the entity stops ("tests too weak").
- Loop (`codegen/silver_loop.py`): generate code -> generate tests (blind) -> static -> sandbox run twice -> gates -> tests -> heal (max 3, code only) -> approval request `SILVER_<entity>` ("silver_generation_failed") and stop. A test that seems wrong is a human decision: the Healer can never edit tests. Registry hit = stored code and tests re-run, zero LLM calls.
- Orchestration (`codegen/silver.py` `run_silver`): requires the run's approved spec AND a green Bronze reconciliation of THAT run (no fallback; Parquet row counts re-checked against it). A failed entity makes dependants `skipped`. `reconcile_silver` reads the written files: Bronze = silver + quarantine per source table, per entity and in total, counts per reason code and per flag, `silver/run_id=<id>/reconciliation.json`; any conservation break raises `ConservationError` after writing the evidence. It does not compare with the answer key (the evaluator will).
- Outputs: `data/lake/silver/run_id=<id>/<entity>.parquet`, `data/lake/quarantine/run_id=<id>/<entity>.parquet` (record_ref, source_table, reason_code, rule_ids, raw_values JSON), `silver/run_id=<id>/reconciliation.json`.
- Generality proof: `tests/test_silver_loop.py::test_swapping_the_rule_pack_changes_the_behaviour_without_touching_src` (a stricter telecom pack gives a different split with the same transform and loop).

## Step 6d: date handling and loop hardening (after the first real Silver runs)
- Diagnosis of the failed entities (run_20261211T103216Z, approvals #35 meter_registry, #36 tariff). The approved spec, the profiler formats and the Bronze values all agree (T04 InstalledAt/RemovedAt: 27 values `YYYY-MM-DD HH:MM:SS`, format `%Y-%m-%d %H:%M:%S%.f`; T09 effective_from/to: 9 values `YYYY-MM-DD`, 3 nulls, format `%Y-%m-%d`). Two PLATFORM causes:
  1. meter_registry: the plan handed polars/chrono formats (`%.f` = optional fraction, `%:z`) to code that parses with Python `strptime`. All 8 generated versions translated `%.f` wrongly, so every installed_at/removed_at became null, which the (correct) generated test caught. Fix: `silver_plan.strptime_formats` derives Python formats deterministically and the plan carries `parse.strptime` = [[python_format, plan_format], ...]; the contract tells both agents to use them and never translate formats. This key is excluded from the fingerprint (it is derived, same meaning), so the entities that already passed keep their registry versions.
  2. tariff: the code was right; the platform's own Test Generator instruction 7 said "a record whose text does not parse is not in silver", which the generated tests applied to legitimately NULL effective_to dates (open-ended tariffs). Both test generations failed the same way and the Healer cannot change tests. Fix: contract and instruction now say null/blank or unparseable text gives a null value, and only a firing rule quarantines a record.
  No spec decision changed: nothing needs re-approval.
- Loop hardening (`silver_loop.py`): `failure_signature` = failing test names + location and source line of the first failing assertion (not values). If two consecutive heals end with the same signature, healing stops, the tests are regenerated ONCE (blind to code, with the failure as feedback), re-run, then healing continues or the gate opens (`same_failure_twice`, `tests_regenerated` in agent_action_log). A passing or reused entity withdraws its stale pending `SILVER_<entity>` request (logged `stale_gate_closed` with id and summary). Gate summaries now name the failing test (`summary_line`).

## Step 7: evaluator and diagnosis
- INVARIANT: the answer key (`data/synthetic/<dataset>/ground_truth/`) is read ONLY by `src/pipelineiq/evaluation/evaluator.py` (and its script `scripts/pipeline/run_evaluation.py`). Tests fail if any other file under `src/` or `scripts/` mentions it, or if any module outside `pipelineiq.evaluation` imports the package (agents, planner, profiler, codegen, prompt builders load without it). Evaluation output (`data/lake/eval/`) is for people only; no agent, prompt, rule pack or fixture ever receives it.
- NO-OVERFITTING RULE: a difference found by the evaluator is fixed only at a general level (rule-pack rule definition, platform contract, planner/profiler logic, test instructions, masking gate). Never record ids, specific values, or rules that exist only for this dataset; never answer-key content in prompts, the pack or fixtures.
- Dataset-specific names (answer-key file and column names, entity map, tolerance) live in `config/evaluation/<dataset>.yaml`, so `src/` stays domain-neutral; the script picks the config whose `rule_pack` matches the run's spec.
- Comparison by record_ref: status and primary reason (precision/recall per code, SILVER as a label, confusion table), flags (tp/fp/fn per flag), canonical value and UTC timestamp of records kept by both sides (abs tolerance 5e-7), PII spans of the key that still appear in the record's silver/quarantine values, row counts per layer and per source file, gap report (expected only: the pipeline has no gap report before Gold). Every mismatch lists the record's Bronze raw values. At most 20 examples per kind.
- Result for `run_20261211T103216Z` (before the fixes below): 19,451 records, status and label accuracy 0.999897 (2 mismatches), 0 missing, 0 unexpected; values 18,427/18,427, timestamps 18,377/18,377; 200/200 PII spans checked, 0 leaked; every reason code precision 1.0 and recall 1.0 except BAD_TIMESTAMP recall 0.846 (11/13). Flags: DATE_PARSED 3/3 and UNIT_CONVERTED 48/48 exact; PII_MASKED 17 vs 14 (3 fp); SCHEMA_MAPPED 0 vs 48 (48 fn). This confirms the Step 6 assumptions (precedence, validity-window semantics, reference against validated Silver).
- Diagnosis and general fixes:
  1. BAD_TIMESTAMP 11 vs 13: two meter_reading records with a well-formed timestamp far in the future (year 2099) went to silver. Cause: the pack's BAD_TIMESTAMP rules were `not_null` only (catch missing or unparseable). Fix: new domain-neutral rule type `valid_timestamp` (null OR strictly after the record's Bronze `load_ts`, UTC; deterministic because load_ts is in the data), and the three BAD_TIMESTAMP rules (meter_reading, voltage_reading, manual_read) use it. Same rule ids and fields: the approved spec stays valid, no re-approval.
  2. SCHEMA_MAPPED 0 vs 48: all 48 are drifted AMI JSON items whose value came from the alternate columns (`timestamp`/`kwh` instead of `ts`/`value`). The generated meter_reading code set the flag only when the preferred column was ABSENT from the table, but Bronze holds the union of a source's columns, so it is present with nulls. The contract left this open and the tests never built that case. Fix: the flag semantics say the flag depends only on which column the value came from; Test Generator instruction 8 requires a table with both columns present.
  3. PII_MASKED 17 vs 14: three manual_read notes starting with a capitalised schema noun were masked as a PERSON by spaCy NER (no personal data in them). Fix: the masking gate drops a STATISTICAL (NER) hit made only of words of the rule pack's own entity and field names (`masking.pack_vocabulary`); rule-based and known-entity hits are unaffected, and real names next to such words are still masked. Over all 29 Bronze free-text values this changes 4 values, each by unmasking only that noun.
- Regeneration: the rule change alters the plan fingerprint of meter_reading, voltage_reading and manual_read only (5 entities reused). Estimate: ~24k tokens per entity without heals (codegen ~11.5k + tests ~12k), ~15k per heal; 72k best case, ~120-160k with 1-2 heals each. Not run automatically.

## How to run Step 7
- `python scripts/pipeline/run_evaluation.py <run_id>` writes `data/lake/eval/run_id=<id>/evaluation.json` and `evaluation.md` (no LLM, no database).

## Step 8a: Gold definitions (rule pack `gold:` section)
- Declarative, validated by `rulepack.py` (`GoldDefinition`): `calendar` (timezone = day boundary, interval_minutes = grid
  step), `period: observed_days` (whole calendar days from the first to the last silver measure timestamp), `measure`
  (entity, key, timestamp, value), `population` (who is expected on the grid and when: [start, end), null = open),
  `pricing` (lookup chain with validity windows, base `rate`, optional time-of-day `window_rate`, optional `daily_fixed`
  amount spread over the day's slots, `label`), `gap_reasons` (precedence of QUARANTINED / EXPLAINED_BY_EVENT /
  UNEXPLAINED, UNEXPLAINED last; `events` opens/closes types), `outputs` (name, kind daily_measure | daily_charge |
  gap_report, column renames per role). It replaces the old `aggregates` section (unused by code; it said per customer).
- Utilities pack: UTC day (the existing billing_day convention), 30-minute grid, meter_registry install window as the
  population, meter -> customer -> customer_tariff (in force) -> tariff version (in force), peak rate with the off-peak
  window in UTC, standing charge per day spread over the expected slots, outage windows OUTAGE_START -> next
  POWER_RESTORE explain gaps. Telecom fixture: a different definition (Asia/Kolkata day, hourly grid, one daily_measure).
- Assumptions (to confirm): the standing charge is part of the daily charge (the pack's earlier aggregate said "usage
  times rate plus standing charge"), apportioned per expected slot; METER_REPLACED and TAMPER explain no gap; a slot is
  explained when it overlaps [outage start, next restore) and an outage with no restore lasts to the period end;
  charges are not rounded (float64; rounding is presentation).

## Step 8b: Gold loop (generate-test-heal, blind property tests)
- Shared loop: `silver_loop.run_entity(..., stage)`; `Stage` names agents, gates, outputs, registry kind and gate prefix.
  `SILVER_STAGE` keeps Silver unchanged; `gold_loop.GOLD_STAGE` = Gold agents, `check_code(gold=True)` (Silver rules +
  zoneinfo, entry `transform_gold(inputs, plan, ctx) -> {"gold": table}`), sandbox `_runner_gold.py`, Gold gates,
  generated tests, mutation check (tests must fail when a gold row is dropped). Max 3 heals, the Healer never edits
  tests, same failure twice regenerates the tests once, failure opens `GOLD_<output>` (gold_generation_failed), a pass
  withdraws a stale one, the registry reuses by `gold_fingerprint(plan)` (zero LLM calls on a second run).
- Contract (`gold_contract.py`) and plan (`gold_plan.py`, from the pack only): inputs are THIS run's validated silver
  tables (Arrow types listed) and, for the gap report, `<measure>__quarantine` = quarantined measure records placed on
  the grid by the platform (`gold_prepare.py` re-derives key and timestamp from raw_values with the Silver plan's own
  read_from/trim/strptime/shift; 801 of 812 placed on the real run, the 11 unplaceable are future/garbage timestamps).
- Agents: Code Generator (contract + plan + `list_inputs`/`get_input_sample`, observations masked), Test Generator (no
  tools, property tests: grid, energy conservation, independent charge re-check on a deterministic sample including
  tariff-change and incomplete days, gap reasons, completeness, determinism), Healer (code + diagnosis only).
- Platform gates (`gold_gates.py` with `gold_grid.py`): exact schema; daily kinds: rows exactly one per (key, day) with
  expected slots and the grid's expected/present counts; daily_measure: energy conservation per key against silver;
  daily_charge: total = energy + fixed, labels sorted/aligned and adding up to the total, priced <= present,
  is_complete consistent; gap_report: rows exactly expected minus present, day of slot, reason vocabulary, quarantined
  reasons consistent with the placed quarantine keys and the pack precedence; determinism on two runs.
- `run_gold.py` requires the approved spec, green Bronze AND green Silver of THIS run (files must still match the
  Silver reconciliation), never an older run. Writes `gold/run_id=<id>/<output>.parquet` and `reconciliation.json`
  (period, silver total and on-grid total, rows outside the grid, expected = present + missing, per output days
  complete/incomplete, charge totals by label, gaps by reason, per key silver vs gold totals and missing counts).
- Dry check (not an output; scratch folder, reference sample code from the tests, no LLM): on the real Silver the
  platform gates and the reference property tests pass for all three outputs: 203 meter-days, 9,600 expected = 8,900
  present + 700 missing slots, 0 silver rows outside the grid.
- Token estimate for the first real run (3 outputs): ~25k per output without heals (code ~12k incl. sample-tool steps,
  tests ~12k), ~15k per heal, ~12k per test regeneration: ~75k best case, ~120-170k with one or two heals each.

## Step 8c: Gold evaluation (evaluator extension)
- Still the only reader of the answer key; names live in the `gold:`, `gap_columns` and `gap_reason_map` keys of
  `config/evaluation/<dataset>.yaml`. Runs only when `data/lake/gold/run_id=<id>/` exists; otherwise says so.
- Daily values/charges: the key's grain is group x day (customer-day), ours key x day (meter-day). Our rows roll up to
  the group through a Silver entity (`group_by`). Per key row: value within `value_tolerance`, charge within
  `money_tolerance` (0.005, the key's charges are pennies), interval counts, label (tariff code) among ours; exact
  match counts and max absolute difference. Each mismatch shows its inputs: silver interval count and sum per key that
  day, our gap reasons that day, our charge rows, assignment rows of the group and the rate rows they name.
- Gap report per (key, interval): slot precision/recall, reason accuracy after mapping ours to the key's causes
  (`QUARANTINED:<code>` -> `<code>`, EXPLAINED_BY_EVENT -> GAP_EXPLAINED, UNEXPLAINED -> GAP_UNEXPLAINED), per cause
  counts and a cross-tab. Each mismatch shows silver that day, quarantined records of that key (same reason first,
  raw values) and events that day.
- Expected difference to confirm on the first real run (from the dry check, not from the key): 13 BAD_TIMESTAMP gaps
  are UNEXPLAINED in ours (11 records cannot be placed on the grid, 2 are future-dated, outside it).

## How to run Step 8 (WSL, from `~/pipelineiq`)
1. `sudo service postgresql start`; Terminal 1: Vault dev server (runbook); Terminal 2: `source scripts/env.sh`, then
   `scripts/vault/seed_llm_secret.sh`.
2. `python scripts/pipeline/run_gold.py run_20261211T103216Z` (real LLM for outputs not in the registry). Run it again:
   zero LLM calls, same Gold.
3. `python scripts/pipeline/run_evaluation.py run_20261211T103216Z` (adds the Gold comparison when Gold exists).
4. If an output fails 3 heals: `python scripts/pipeline/approvals.py list --status pending` shows `GOLD_<output>`.

## How to run Step 6 (WSL, from `~/pipelineiq`)
1. `sudo service postgresql start`; Terminal 1: Vault dev server as in the runbook; Terminal 2: `source scripts/env.sh`, `scripts/vault/seed_llm_secret.sh`.
2. The run needs an approved spec and a green Bronze: `python scripts/pipeline/approvals.py list --status pending`, `python scripts/pipeline/approvals.py finalize <run_id>` (if the policy changed: `python scripts/pipeline/rescore_spec.py <run_id>` first), `python scripts/pipeline/run_bronze.py <run_id>`.
3. `python scripts/pipeline/run_silver.py <run_id>` (real LLM for entities without a stored transform; about 3 agent calls per entity). Re-run it: zero LLM calls, same Silver.
4. Output and evidence as listed above. If an entity fails 3 heals: `approvals.py list --status pending` shows `SILVER_<entity>` with the diagnosis; `data/lake/debug/run_id=<id>/` holds agent transcripts; dependants are reported `skipped`.

## Known gaps and limitations
- `readers.py` `read_ami_json` hardcodes the AMI JSON shape (batches/readings/events). It is excluded from the domain-word test. Step 5 generated loaders are meant to replace per-source loader logic.
- Step 4 (incl. items 0 and 0b) is not yet verified with a real LLM run. Expected: MDM CSV timestamp (END, shift -30 min) is an approval-required timestamp_semantics decision; the Wh batch is a declared unit and HIGH.
- Step 5 limits: the sandbox is not a hard security boundary (no chroot); the Gate-2 approval for a failed Bronze table is recorded but nothing consumes its decision yet (retry after approval is manual: fix, delete the failed registry version or re-run); tests and the reconciliation oracle rely on `readers.read_source` (incl. the hard-coded JSON reader) until a generic structure-driven oracle replaces it; Bronze `load_ts` is a string.
- Nested JSON fields without a column id (e.g. batch `unit`) can only be cited as `value:T##=text`; the Planner may find unit_convert's `unit_source` awkward there (then it must mark the decision inferred).
- Masking: NER hits made only of pack vocabulary are no longer masked (Step 7). A street-like phrase without a street suffix ("0 <Name> Islands, <Town>") is not masked by the address regex; the answer key does not count it as PII, so it is noted, not changed.
- PII recall is measured only by the evaluator (spans of the key that remain in Silver/quarantine values), never at run time.
- Step 6 limits: a stale pending SILVER_<entity> request is withdrawn (deleted, logged) rather than kept with a closed status; the Gate-2 approval of a failed Silver entity is recorded but nothing consumes its decision (retry is manual); validity-window start/end open-ended semantics, exclusive end, precedence order and "reference = validated Silver of the referenced entity" are assumptions to confirm against the evaluator; uncastable numbers become null and surface as MISSING_VALUE (no separate bad-number code); unit conversion applies only when the unit column equals the convention's `from_unit` (unknown units are left unconverted without a flag); the platform has no second, independent rule evaluator (independent re-checks are in the generated tests, whose weakness is only probed by the drop-a-record mutation); Silver `source_table` is the table id (T##), meaningful only within a run.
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
- Airflow 3.3.2 is installed but no DAG exists yet; keep it stopped until the DAG step (memory).
