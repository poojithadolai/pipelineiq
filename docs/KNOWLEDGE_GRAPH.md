# PipelineIQ knowledge graph (generated - edit KNOWLEDGE_GRAPH.yaml, not this file)

Updated: 2026-12-13. Nodes: 162, edges: 228.

```mermaid
flowchart LR
  subgraph layers[Data layers]
    L_LANDING["Landing"]
    L_PROFILE["Profile"]
    L_BRONZE["Bronze"]
    L_SILVER["Silver + Quarantine"]
    L_LEDGER["Reconciliation ledger"]
    L_GOLD["Gold  daily_consumption"]
  end
  subgraph components[Platform components]
    C_SETTINGS["settings.py"]
    C_CREDENTIALS["credentials.py  Vault loader"]
    C_LLM["llm.py  LLMClient"]
    C_READERS["readers.py  csv json parquet xlsx"]
    C_OPS_STORE["ops_store.py"]
    C_LANDING["landing.py"]
    C_PROFILER["profiler.py  deterministic profile"]
    C_MASKING["masking.py  MaskingGate; NER hits made only of pack vocabulary or platform/pack ids are not personal"]
    C_GUARDED_LLM["guarded_llm.py"]
    C_RULEPACK["rulepack.py  loader and validation"]
    C_SIGNALS["profile_signals.py  S001.."]
    C_INVENTORY["profile_inventory.py  T##"]
    C_AGENT_BASE["agents/base.py  Agent"]
    C_AGENT_SPEC["agents/agent_spec.py"]
    C_EVIDENCE["evidence.py  verbatim quote checks"]
    C_APPROVAL_POLICY["ApprovalPolicy in rulepack.py + approval_policy in rule packs"]
    C_SPEC["spec.py  PlannerOutput"]
    C_CONFIDENCE["confidence.py"]
    C_SPEC_APPROVAL["spec_approval.py  decide"]
    C_RUNS["runs.py  latest landed run"]
    C_CONTRACT["codegen/contract.py  Bronze contract text"]
    C_CODEGEN_REGISTRY["codegen/registry.py  generated code store"]
    C_STATIC_CHECK["codegen/static_check.py  AST reviewer"]
    C_BRONZE["codegen/bronze.py  run_bronze"]
    C_SILVER_CONTRACT["codegen/silver_contract.py  Silver contract"]
    C_SILVER_PLAN["codegen/silver_plan.py  per-entity plan from spec + pack + profile"]
    C_SILVER_PREPARE["codegen/silver_prepare.py  platform masking pre-step"]
    C_SILVER_GATES["codegen/silver_gates.py  schema"]
    C_SILVER_LOOP["codegen/silver_loop.py  generate-test-heal per entity"]
    C_SILVER["codegen/silver.py  run_silver"]
    C_RESCORE["rescore.py  rescore saved spec decisions without the LLM"]
    C_SANDBOX["codegen/sandbox.py  subprocess runner"]
    C_LANDED_FACTS["codegen/landed.py  landed facts and oracle Bronze from the deterministic readers"]
    C_BRONZE_LOOP["codegen/bronze_loop.py  generate-test-heal per table"]
    C_EVALUATOR["evaluation/evaluator.py  record-level scores vs answer key; Gold daily value/charge rolled up to the key grain and gap report per interval"]
    C_ORCHESTRATION["orchestration.py  run_script"]
    C_REPORT["report.py  collect and render_html build one self-contained run report with masked free text; token cost over all attempts and for the versions in use"]
    SENSOR_APPROVAL_GATE["ApprovalGateSensor  reschedule sensor; open only with pipeline_spec.approved.json AND no pending approval_request; prints approvals.py commands; timeout fails clearly"]
    C_GOLD_CONTRACT["codegen/gold_contract.py  Gold contract - calendar"]
    C_GOLD_PLAN["codegen/gold_plan.py  per-output plan from the pack gold section"]
    C_GOLD_PREPARE["codegen/gold_prepare.py  places quarantined measure records on the grid with the Silver plan"]
    C_GOLD_GRID["codegen/gold_grid.py  platform period"]
    C_GOLD_GATES["codegen/gold_gates.py  schema"]
    C_GOLD_LOOP["codegen/gold_loop.py  GOLD_STAGE of the shared loop"]
    C_GOLD["codegen/gold.py  run_gold"]
    C_TABLE_IDENTITY["table_identity.py  logical table id = stem without digit-only parts + extension + table; match_tables pairs unique identities"]
    C_DRIFT["drift.py  deterministic detector; findings COLUMN_RENAMED_CANDIDATE with computed score"]
    C_DRIFT_PLAN["drift_plan.py  planner in drift mode without LLM; inherits decisions; one DR_T## approval per changed table; DX_T## ignored extra columns; spec v N+1 with parent and spec_diff"]
    C_LINEAGE["codegen/lineage.py  drift report location; fingerprints of the previous approved run as evolve parent hints"]
    C_EQUIVALENCE["equivalence.py  compare two runs from lake outputs; Silver/quarantine/Gold equal"]
  end
  subgraph agents[Agents]
    A_SILVER_AGENTS["Silver Code Generator"]
    A_PROFILER["Profiler agent"]
    A_PLANNER["Planner agent"]
    A_CODEGEN["Code Generator  Bronze"]
    A_TESTGEN["Test Generator  Bronze"]
    A_REVIEWER["Reviewer  static checks + sandbox; deterministic code"]
    A_HEALER["Self-Healing agent  Healer"]
    A_REPORTER["Reporter"]
    A_GOLD_AGENTS["Gold Code Generator"]
    A_INSIGHTS["Insights agent  charts on request"]
  end
  subgraph data_assets[Data assets]
    D_SILVER["data/lake/silver/run_id=*/ entity .parquet"]
    D_QUARANTINE["data/lake/quarantine/run_id=*/ entity .parquet  record_ref"]
    D_SILVER_RECON["data/lake/silver/run_id=*/reconciliation.json"]
    D_GENERATED["data/lake/generated/ fingerprint /v N /  code.py tests.py meta.json"]
    D_BRONZE_RECON["data/lake/bronze/run_id=*/reconciliation.json"]
    D_BRONZE["data/lake/bronze/run_id=*/T##.parquet"]
    D_EVALUATION["data/lake/eval/run_id=*/evaluation.json + evaluation.md  for people only"]
    D_REPORT["data/lake/report/run_id=*/report.html  offline"]
    D_GOLD["data/lake/gold/run_id=*/ output .parquet  daily_consumption"]
    D_GOLD_RECON["data/lake/gold/run_id=*/reconciliation.json  silver vs gold totals per key"]
    D_SOURCES["4 source extracts  MDM csv"]
    D_REFERENCE["reference data  customer_master"]
    D_ANSWER_KEY["ground_truth/  answer key; agents must never see"]
    D_MANIFEST["dataset_manifest.json  counts"]
    D_LANDING_FILES["data/lake/landing/run_id=*"]
    D_PROFILE_JSON["data/lake/profile/run_id=*/profile.json"]
    D_FINDINGS_JSON["data/lake/findings/run_id=*/findings.json"]
    D_DEBUG["data/lake/debug/run_id=*/*_transcript.txt"]
    D_SPEC_JSON["data/lake/spec/run_id=*/pipeline_spec .approved .json"]
    D_DRIFT_REPORT["data/lake/drift/run_id=*/drift_report.json  mode inherit or full_planning_required or none; findings per table; lineage hints"]
    D_SPEC_DIFF["data/lake/spec/run_id=*/spec_diff.json  changes between spec version N and N+1"]
    D_EQUIVALENCE["data/lake/report/run_id=*/equivalence.json"]
  end
  subgraph db_tables[Ops database tables]
    T_PIPELINE_RUN["pipeline_run"]
    T_FILE_REGISTRY["source_file_registry"]
    T_PROMPT_AUDIT["prompt_audit_log"]
    T_AGENT_ACTIONS["agent_action_log"]
    T_APPROVAL["approval_request"]
    T_LEDGER["reconciliation_ledger"]
    T_QUARANTINE_IDX["quarantine index"]
  end
  subgraph externals[External services]
    X_VAULT["HashiCorp Vault dev server  in-memory"]
    X_FOUNDRY["Azure AI Foundry"]
    X_POSTGRES["PostgreSQL 16 db pipelineiq_ops"]
    X_AIRFLOW["Airflow 3.3.2  LocalExecutor; stopped by default; DAGs in dags/ via AIRFLOW__CORE__DAGS_FOLDER from scripts/env.sh"]
    X_PRESIDIO["Presidio + spaCy en_core_web_sm"]
  end
  subgraph configs[Configuration]
    CFG_EVAL_UTIL["evaluation config  answer-key file and column names"]
    CFG_PACK_UTIL["rulepacks/utilities_smart_meter"]
    CFG_PACK_TELECOM["telecom_min proof pack  test fixture"]
    CFG_AGENT_DEFS["agents/definitions/*.md  profiler.md"]
    CFG_ENV["scripts/env.sh and .env  DB passwords"]
  end
  D_SOURCES -->|input_of| C_LANDING
  D_REFERENCE -->|input_of| C_LANDING
  D_MANIFEST -->|verifies_checksums_of| C_LANDING
  C_LANDING -->|writes| D_LANDING_FILES
  C_LANDING -->|writes| T_PIPELINE_RUN
  C_LANDING -->|writes| T_FILE_REGISTRY
  C_LANDING -->|implements| L_LANDING
  C_READERS -->|used_by| C_PROFILER
  D_LANDING_FILES -->|input_of| C_PROFILER
  C_PROFILER -->|writes| D_PROFILE_JSON
  C_PROFILER -->|implements| L_PROFILE
  C_MASKING -->|masks_samples_for| C_PROFILER
  C_MASKING -->|masks_prompts_for| C_GUARDED_LLM
  CFG_PACK_UTIL -->|configures  pii_policy.yaml| C_MASKING
  D_REFERENCE -->|source_of_known_entities| C_MASKING
  X_PRESIDIO -->|powers| C_MASKING
  X_VAULT -->|provides_secret| C_CREDENTIALS
  C_CREDENTIALS -->|configures| C_LLM
  C_LLM -->|calls| X_FOUNDRY
  C_LLM -->|wrapped_by| C_GUARDED_LLM
  C_GUARDED_LLM -->|logs| T_PROMPT_AUDIT
  C_GUARDED_LLM -->|logs| T_AGENT_ACTIONS
  C_OPS_STORE -->|writes| X_POSTGRES
  C_GUARDED_LLM -->|used_by| C_AGENT_BASE
  C_AGENT_SPEC -->|loads_definitions_for| C_AGENT_BASE
  CFG_AGENT_DEFS -->|input_of| C_AGENT_SPEC
  C_AGENT_BASE -->|base_of| A_PROFILER
  D_PROFILE_JSON -->|input_of| A_PROFILER
  C_SIGNALS -->|supplies_signals| A_PROFILER
  C_INVENTORY -->|supplies_ids| A_PROFILER
  CFG_PACK_UTIL -->|supplies_domain_brief| A_PROFILER
  A_PROFILER -->|writes| D_FINDINGS_JSON
  A_PROFILER -->|writes_on_failure| D_DEBUG
  C_EVIDENCE -->|verifies_dismissal_quotes_fo| A_PROFILER
  C_APPROVAL_POLICY -->|configures| C_CONFIDENCE
  C_RULEPACK -->|loads_and_validates| CFG_PACK_UTIL
  C_RULEPACK -->|loads_and_validates| CFG_PACK_TELECOM
  D_FINDINGS_JSON -->|input_of| A_PLANNER
  CFG_PACK_UTIL -->|input_of| A_PLANNER
  A_PLANNER -->|produces| C_SPEC
  C_SPEC -->|saved_as| D_SPEC_JSON
  C_CONFIDENCE -->|scores_decisions_of| A_PLANNER
  C_CONFIDENCE -->|creates_requests| T_APPROVAL
  D_SPEC_JSON -->|input_of| A_CODEGEN
  A_CODEGEN -->|generates_code_for| L_BRONZE
  A_CODEGEN -->|generates_code_for| L_SILVER
  A_CODEGEN -->|generates_code_for| L_GOLD
  D_SPEC_JSON -->|input_of| A_TESTGEN
  CFG_PACK_UTIL -->|input_of| A_TESTGEN
  A_TESTGEN -->|tests_run_by| A_REVIEWER
  A_CODEGEN -->|code_checked_by| A_REVIEWER
  C_SANDBOX -->|used_by| A_REVIEWER
  A_REVIEWER -->|failures_go_to| A_HEALER
  A_HEALER -->|patches_output_of| A_CODEGEN
  L_BRONZE -->|feeds| L_SILVER
  L_SILVER -->|feeds| L_LEDGER
  L_LEDGER -->|gates| L_GOLD
  L_LEDGER -->|writes| T_LEDGER
  C_EVALUATOR -->|reads_only_here| D_ANSWER_KEY
  C_EVALUATOR -->|scores| L_SILVER
  D_ANSWER_KEY -->|FORBIDDEN_input| A_CODEGEN
  D_ANSWER_KEY -->|FORBIDDEN_input| A_TESTGEN
  A_REPORTER -->|summarises| L_LEDGER
  A_INSIGHTS -->|reads_aggregates_of| L_GOLD
  CFG_PACK_UTIL -->|supplies_default_unit_and_op| C_SPEC
  C_GUARDED_LLM -->|flags_trusted_static| T_PROMPT_AUDIT
  C_SPEC_APPROVAL -->|reads_and_decides| T_APPROVAL
  C_SPEC_APPROVAL -->|finalizes_to_approved| D_SPEC_JSON
  A_PLANNER -->|opens_requests| T_APPROVAL
  C_EVIDENCE -->|verifies_quotes_for| A_PLANNER
  C_CONTRACT -->|trusted_static_input_of| A_CODEGEN
  C_CONTRACT -->|trusted_static_input_of| A_TESTGEN
  C_CONTRACT -->|trusted_static_input_of| A_HEALER
  C_LANDED_FACTS -->|supplies_facts_without_value| A_TESTGEN
  C_LANDED_FACTS -->|oracle_for_tests_and_reconci| C_BRONZE_LOOP
  C_BRONZE_LOOP -->|runs| A_CODEGEN
  C_BRONZE_LOOP -->|runs| A_TESTGEN
  C_BRONZE_LOOP -->|runs| A_HEALER
  C_BRONZE_LOOP -->|uses| C_STATIC_CHECK
  C_BRONZE_LOOP -->|uses| C_SANDBOX
  C_BRONZE_LOOP -->|reuses_by_fingerprint| C_CODEGEN_REGISTRY
  C_CODEGEN_REGISTRY -->|stores| D_GENERATED
  C_BRONZE_LOOP -->|writes| D_BRONZE
  C_BRONZE_LOOP -->|opens_gate2_on_three_failed_| T_APPROVAL
  D_SPEC_JSON -->|approved_version_required_by| C_BRONZE
  C_BRONZE -->|runs_per_table| C_BRONZE_LOOP
  C_BRONZE -->|writes| D_BRONZE_RECON
  C_BRONZE -->|implements| L_BRONZE
  L_BRONZE -->|feeds_only_when_reconciled| L_SILVER
  C_RESCORE -->|rescores_with| C_CONFIDENCE
  C_RESCORE -->|withdraws_pending_and_opens_| T_APPROVAL
  CFG_PACK_UTIL -->|supplies_interval_scope_and_| C_CONFIDENCE
  C_SILVER_CONTRACT -->|trusted_static_input_of| A_SILVER_AGENTS
  C_SILVER_PLAN -->|trusted_static_input_of| A_SILVER_AGENTS
  D_SPEC_JSON -->|approved_version_required_by| C_SILVER_PLAN
  CFG_PACK_UTIL -->|vocabulary_precedence_flags_| C_SILVER_PLAN
  D_BRONZE -->|input_of| C_SILVER_PREPARE
  C_MASKING -->|masks_personal_data_and_free| C_SILVER_PREPARE
  C_SILVER_LOOP -->|runs| A_SILVER_AGENTS
  C_SILVER_LOOP -->|deterministic_gates| C_SILVER_GATES
  C_SILVER_LOOP -->|uses_silver_mode| C_STATIC_CHECK
  C_SILVER_LOOP -->|uses| C_SANDBOX
  C_SILVER_LOOP -->|reuses_by_plan_fingerprint| C_CODEGEN_REGISTRY
  C_SILVER_LOOP -->|opens_gate2_silver_generatio| T_APPROVAL
  C_SILVER -->|runs_per_entity_in_dependenc| C_SILVER_LOOP
  C_SILVER -->|uses| C_SILVER_PLAN
  C_SILVER -->|uses| C_SILVER_PREPARE
  C_SILVER -->|writes| D_SILVER
  C_SILVER -->|writes| D_QUARANTINE
  C_SILVER -->|writes| D_SILVER_RECON
  D_BRONZE_RECON -->|green_required_by| C_SILVER
  C_SILVER -->|implements| L_SILVER
  CFG_EVAL_UTIL -->|configures| C_EVALUATOR
  C_EVALUATOR -->|reads| D_SILVER
  C_EVALUATOR -->|scores| D_GOLD
  C_EVALUATOR -->|reads| D_QUARANTINE
  C_EVALUATOR -->|reads_raw_values_for_mismatc| D_BRONZE
  C_EVALUATOR -->|writes| D_EVALUATION
  CFG_PACK_UTIL -->|gold_section_feeds| C_GOLD_PLAN
  C_GOLD_CONTRACT -->|trusted_static_input_of| A_GOLD_AGENTS
  C_GOLD_PLAN -->|trusted_static_input_of| A_GOLD_AGENTS
  C_GOLD_LOOP -->|is_a_stage_of| C_SILVER_LOOP
  C_GOLD_LOOP -->|runs| A_GOLD_AGENTS
  C_GOLD_LOOP -->|deterministic_gates| C_GOLD_GATES
  C_GOLD_GATES -->|uses| C_GOLD_GRID
  C_GOLD_LOOP -->|uses_gold_mode| C_STATIC_CHECK
  C_GOLD_LOOP -->|uses| C_SANDBOX
  C_GOLD_LOOP -->|reuses_by_plan_fingerprint| C_CODEGEN_REGISTRY
  C_GOLD_LOOP -->|opens_gate2_gold_generation_| T_APPROVAL
  C_GOLD -->|runs_per_output| C_GOLD_LOOP
  C_GOLD -->|uses| C_GOLD_PREPARE
  C_GOLD -->|reads_only_when_reconciled| D_SILVER
  C_GOLD -->|reads_for_gap_reasons| D_QUARANTINE
  C_GOLD -->|writes| D_GOLD
  C_GOLD -->|writes| D_GOLD_RECON
  L_SILVER -->|feeds_only_when_reconciled| L_GOLD
  SENSOR_APPROVAL_GATE -->|reads_pending| T_APPROVAL
  C_REPORT -->|writes| D_REPORT
  C_REPORT -->|reads_llm_usage_and_code_ver| T_AGENT_ACTIONS
  C_REPORT -->|reads_human_decisions| T_APPROVAL
  C_REPORT -->|reads| D_GOLD_RECON
  C_REPORT -->|reads_masked_examples| D_QUARANTINE
  C_REPORT -->|masks_free_text_with| C_MASKING
  C_DRIFT_PLAN -->|uses| C_DRIFT
  C_DRIFT -->|pairs_tables_with| C_TABLE_IDENTITY
  C_DRIFT -->|uses_type_hints| C_INVENTORY
  C_DRIFT_PLAN -->|maps_ids_between_runs_by_nam| C_INVENTORY
  C_DRIFT_PLAN -->|builds_spec_version_n_plus_1| C_SPEC
  C_DRIFT_PLAN -->|finalizes_when_no_approval_n| C_SPEC_APPROVAL
  C_DRIFT_PLAN -->|one_request_per_changed_tabl| T_APPROVAL
  C_DRIFT_PLAN -->|computes_parent_fingerprints| C_LINEAGE
  C_DRIFT_PLAN -->|writes| D_DRIFT_REPORT
  C_DRIFT_PLAN -->|writes| D_SPEC_DIFF
  C_DRIFT_PLAN -->|logs_drift_detected_decision| T_AGENT_ACTIONS
  C_LINEAGE -->|parent_hints_for_evolve| C_BRONZE_LOOP
  C_LINEAGE -->|parent_hints_for_evolve| C_SILVER_LOOP
  C_REPORT -->|reads_schema_drift_section| D_DRIFT_REPORT
  C_EQUIVALENCE -->|writes| D_EQUIVALENCE
  C_REPORT -->|reads_equivalence_section| D_EQUIVALENCE
  style L_LEDGER stroke-dasharray: 5 5
  style A_REPORTER stroke-dasharray: 5 5
  style A_INSIGHTS stroke-dasharray: 5 5
  style T_LEDGER stroke-dasharray: 5 5
  style T_QUARANTINE_IDX stroke-dasharray: 5 5
```

Dashed boxes are pending (not built yet).

## Principles

| id | name | status | path / note |
|---|---|---|---|
| P_AGENTS_BUILD | Agents write code; gates decide |  |  |
| P_NO_BULK_TO_LLM | LLM never sees bulk or unmasked data |  |  |
| P_GENERATE_ONCE | Generate once |  |  |
| P_BLIND_TESTS | Test generator blind to code; code generator blind to answer key |  |  |
| P_RECONCILE | landed = silver + quarantine |  |  |
| P_NEUTRAL_SRC | src/ is domain-neutral; domain lives in rule packs |  |  |
| INV_ANSWER_KEY_EVALUATOR_ONLY | The answer key is read only by the evaluator; nothing else in src/ or scripts/ mentions it; no generation module imports pipelineiq.evaluation (tests/test_evaluator.py) |  |  |
| P_NO_OVERFITTING | Evaluator findings are fixed only at a general level (pack rule definition |  |  |

## Data layers

| id | name | status | path / note |
|---|---|---|---|
| L_LANDING | Landing | done |  |
| L_PROFILE | Profile | done |  |
| L_BRONZE | Bronze | done |  |
| L_SILVER | Silver + Quarantine | done | real run green for run_20261211T103216Z; evaluator label accuracy 1.0 after Step 7 |
| L_LEDGER | Reconciliation ledger | pending |  |
| L_GOLD | Gold (daily_consumption | built | fake-LLM tested; first real run pending (run_gold.py) |

## Platform components

| id | name | status | path / note |
|---|---|---|---|
| C_SETTINGS | settings.py | done | src/pipelineiq/settings.py |
| C_CREDENTIALS | credentials.py (Vault loader) | done | src/pipelineiq/credentials.py |
| C_LLM | llm.py (LLMClient | done | src/pipelineiq/llm.py |
| C_READERS | readers.py (csv json parquet xlsx) | done | src/pipelineiq/readers.py |
| C_OPS_STORE | ops_store.py | done | src/pipelineiq/ops_store.py |
| C_LANDING | landing.py | done | src/pipelineiq/landing.py |
| C_PROFILER | profiler.py (deterministic profile) | done | src/pipelineiq/profiler.py |
| C_MASKING | masking.py (MaskingGate; NER hits made only of pack vocabulary or platform/pack ids are not personal) | done | src/pipelineiq/masking.py |
| C_GUARDED_LLM | guarded_llm.py | done | src/pipelineiq/guarded_llm.py |
| C_RULEPACK | rulepack.py (loader and validation) | done | src/pipelineiq/rulepack.py |
| C_SIGNALS | profile_signals.py (S001..) | done | src/pipelineiq/profile_signals.py |
| C_INVENTORY | profile_inventory.py (T## | done | src/pipelineiq/profile_inventory.py |
| C_AGENT_BASE | agents/base.py (Agent | done | src/pipelineiq/agents/base.py |
| C_AGENT_SPEC | agents/agent_spec.py | done | src/pipelineiq/agents/agent_spec.py |
| C_EVIDENCE | evidence.py (verbatim quote checks) | done | src/pipelineiq/evidence.py |
| C_APPROVAL_POLICY | ApprovalPolicy in rulepack.py + approval_policy in rule packs | done | src/pipelineiq/rulepack.py |
| C_SPEC | spec.py (PlannerOutput | done | src/pipelineiq/spec.py |
| C_CONFIDENCE | confidence.py | done | src/pipelineiq/confidence.py |
| C_SPEC_APPROVAL | spec_approval.py (decide | done | src/pipelineiq/spec_approval.py |
| C_RUNS | runs.py (latest landed run) | done | src/pipelineiq/runs.py |
| C_CONTRACT | codegen/contract.py (Bronze contract text) | done | src/pipelineiq/codegen/contract.py |
| C_CODEGEN_REGISTRY | codegen/registry.py (generated code store | done | src/pipelineiq/codegen/registry.py |
| C_STATIC_CHECK | codegen/static_check.py (AST reviewer) | done | src/pipelineiq/codegen/static_check.py |
| C_BRONZE | codegen/bronze.py (run_bronze | done | src/pipelineiq/codegen/bronze.py |
| C_SILVER_CONTRACT | codegen/silver_contract.py (Silver contract | done | src/pipelineiq/codegen/silver_contract.py |
| C_SILVER_PLAN | codegen/silver_plan.py (per-entity plan from spec + pack + profile | done | src/pipelineiq/codegen/silver_plan.py |
| C_SILVER_PREPARE | codegen/silver_prepare.py (platform masking pre-step | done | src/pipelineiq/codegen/silver_prepare.py |
| C_SILVER_GATES | codegen/silver_gates.py (schema | done | src/pipelineiq/codegen/silver_gates.py |
| C_SILVER_LOOP | codegen/silver_loop.py (generate-test-heal per entity) | done | src/pipelineiq/codegen/silver_loop.py |
| C_SILVER | codegen/silver.py (run_silver | done | src/pipelineiq/codegen/silver.py |
| C_RESCORE | rescore.py (rescore saved spec decisions without the LLM) | done | src/pipelineiq/rescore.py |
| C_SANDBOX | codegen/sandbox.py (subprocess runner) | done | src/pipelineiq/codegen/sandbox.py |
| C_LANDED_FACTS | codegen/landed.py (landed facts and oracle Bronze from the deterministic readers) | done | src/pipelineiq/codegen/landed.py |
| C_BRONZE_LOOP | codegen/bronze_loop.py (generate-test-heal per table) | done | src/pipelineiq/codegen/bronze_loop.py |
| C_EVALUATOR | evaluation/evaluator.py (record-level scores vs answer key; Gold daily value/charge rolled up to the key grain and gap report per interval | done | src/pipelineiq/evaluation/evaluator.py |
| C_ORCHESTRATION | orchestration.py (run_script | done | src/pipelineiq/orchestration.py |
| C_REPORT | report.py (collect and render_html build one self-contained run report with masked free text; token cost over all attempts and for the versions in use) | done | src/pipelineiq/report.py |
| SENSOR_APPROVAL_GATE | ApprovalGateSensor (reschedule sensor; open only with pipeline_spec.approved.json AND no pending approval_request; prints approvals.py commands; timeout fails clearly) | done | dags/pipelineiq_dag.py |
| C_GOLD_CONTRACT | codegen/gold_contract.py (Gold contract - calendar | done | src/pipelineiq/codegen/gold_contract.py |
| C_GOLD_PLAN | codegen/gold_plan.py (per-output plan from the pack gold section) | done | src/pipelineiq/codegen/gold_plan.py |
| C_GOLD_PREPARE | codegen/gold_prepare.py (places quarantined measure records on the grid with the Silver plan) | done | src/pipelineiq/codegen/gold_prepare.py |
| C_GOLD_GRID | codegen/gold_grid.py (platform period | done | src/pipelineiq/codegen/gold_grid.py |
| C_GOLD_GATES | codegen/gold_gates.py (schema | done | src/pipelineiq/codegen/gold_gates.py |
| C_GOLD_LOOP | codegen/gold_loop.py (GOLD_STAGE of the shared loop) | done | src/pipelineiq/codegen/gold_loop.py |
| C_GOLD | codegen/gold.py (run_gold | done | src/pipelineiq/codegen/gold.py |
| C_TABLE_IDENTITY | table_identity.py (logical table id = stem without digit-only parts + extension + table; match_tables pairs unique identities) | done | src/pipelineiq/table_identity.py |
| C_DRIFT | drift.py (deterministic detector; findings COLUMN_RENAMED_CANDIDATE with computed score | done | src/pipelineiq/drift.py |
| C_DRIFT_PLAN | drift_plan.py (planner in drift mode without LLM; inherits decisions; one DR_T## approval per changed table; DX_T## ignored extra columns; spec v N+1 with parent and spec_diff) | done | src/pipelineiq/drift_plan.py |
| C_LINEAGE | codegen/lineage.py (drift report location; fingerprints of the previous approved run as evolve parent hints) | done | src/pipelineiq/codegen/lineage.py |
| C_EQUIVALENCE | equivalence.py (compare two runs from lake outputs; Silver/quarantine/Gold equal | done | src/pipelineiq/equivalence.py |

## Agents

| id | name | status | path / note |
|---|---|---|---|
| A_SILVER_AGENTS | Silver Code Generator | done | src/pipelineiq/agents/silver_agents.py |
| A_PROFILER | Profiler agent | done | src/pipelineiq/agents/profiler_agent.py |
| A_PLANNER | Planner agent | done | src/pipelineiq/agents/planner_agent.py |
| A_CODEGEN | Code Generator (Bronze) | done | src/pipelineiq/agents/codegen_agents.py |
| A_TESTGEN | Test Generator (Bronze) | done |  |
| A_REVIEWER | Reviewer (static checks + sandbox; deterministic code | done |  |
| A_HEALER | Self-Healing agent (Healer) | done |  |
| A_REPORTER | Reporter | pending |  |
| A_GOLD_AGENTS | Gold Code Generator | done | src/pipelineiq/agents/gold_agents.py |
| A_INSIGHTS | Insights agent (charts on request) | pending |  |

## Configuration

| id | name | status | path / note |
|---|---|---|---|
| CFG_EVAL_UTIL | evaluation config (answer-key file and column names |  | config/evaluation/utilities_smart_meter_v1.yaml |
| CFG_PACK_UTIL | rulepacks/utilities_smart_meter |  | rulepacks/utilities_smart_meter/ |
| CFG_PACK_TELECOM | telecom_min proof pack (test fixture) |  | tests/fixtures/rulepacks/telecom_min/ |
| CFG_AGENT_DEFS | agents/definitions/*.md (profiler.md |  |  |
| CFG_ENV | scripts/env.sh and .env (DB passwords |  |  |

## Data assets

| id | name | status | path / note |
|---|---|---|---|
| D_SILVER | data/lake/silver/run_id=*/<entity>.parquet |  |  |
| D_QUARANTINE | data/lake/quarantine/run_id=*/<entity>.parquet (record_ref |  |  |
| D_SILVER_RECON | data/lake/silver/run_id=*/reconciliation.json |  |  |
| D_GENERATED | data/lake/generated/<fingerprint>/v<N>/ (code.py tests.py meta.json) |  |  |
| D_BRONZE_RECON | data/lake/bronze/run_id=*/reconciliation.json |  |  |
| D_BRONZE | data/lake/bronze/run_id=*/T##.parquet |  |  |
| D_EVALUATION | data/lake/eval/run_id=*/evaluation.json + evaluation.md (for people only) |  |  |
| D_REPORT | data/lake/report/run_id=*/report.html (offline |  |  |
| D_GOLD | data/lake/gold/run_id=*/<output>.parquet (daily_consumption |  |  |
| D_GOLD_RECON | data/lake/gold/run_id=*/reconciliation.json (silver vs gold totals per key |  |  |
| D_SOURCES | 4 source extracts (MDM csv |  | data/synthetic/utilities_smart_meter_v1/source_extracts/ |
| D_REFERENCE | reference data (customer_master |  |  |
| D_ANSWER_KEY | ground_truth/ (answer key; agents must never see) |  | data/synthetic/utilities_smart_meter_v1/ground_truth/ |
| D_MANIFEST | dataset_manifest.json (counts |  |  |
| D_LANDING_FILES | data/lake/landing/run_id=* |  |  |
| D_PROFILE_JSON | data/lake/profile/run_id=*/profile.json |  |  |
| D_FINDINGS_JSON | data/lake/findings/run_id=*/findings.json |  |  |
| D_DEBUG | data/lake/debug/run_id=*/*_transcript.txt |  |  |
| D_SPEC_JSON | data/lake/spec/run_id=*/pipeline_spec(.approved).json |  |  |
| D_DRIFT_REPORT | data/lake/drift/run_id=*/drift_report.json (mode inherit or full_planning_required or none; findings per table; lineage hints) |  |  |
| D_SPEC_DIFF | data/lake/spec/run_id=*/spec_diff.json (changes between spec version N and N+1) |  |  |
| D_EQUIVALENCE | data/lake/report/run_id=*/equivalence.json |  |  |

## Ops database tables

| id | name | status | path / note |
|---|---|---|---|
| T_PIPELINE_RUN | pipeline_run |  |  |
| T_FILE_REGISTRY | source_file_registry |  |  |
| T_PROMPT_AUDIT | prompt_audit_log |  |  |
| T_AGENT_ACTIONS | agent_action_log |  |  |
| T_APPROVAL | approval_request |  |  |
| T_LEDGER | reconciliation_ledger | pending |  |
| T_QUARANTINE_IDX | quarantine index | pending |  |

## Scripts

| id | name | status | path / note |
|---|---|---|---|
| S_RUN_SILVER | scripts/pipeline/run_silver.py (approved spec + green Bronze -> Silver + quarantine |  |  |
| S_RUN_EVALUATION | run_evaluation.py <run_id> | done | scripts/pipeline/run_evaluation.py |
| DAG_PIPELINEIQ | dags/pipelineiq_dag.py (landing_and_profile -> drift_check -> profiler_agent -> planner -> approval_gate -> bronze -> silver -> gold -> run_report; run_id via XCom | done |  |
| DAG_DEV_EVALUATION | dags/pipelineiq_dev_evaluation_dag.py (DEV ONLY | done |  |
| S_BUILD_RUN_REPORT | scripts/pipeline/build_run_report.py (lake + ops DB + reconciliation files -> report.html | done |  |
| S_RUN_GOLD | scripts/pipeline/run_gold.py (approved spec + green Bronze + green Silver -> Gold |  |  |
| S_INIT_DB | scripts/ops/init_ops_db.py |  |  |
| S_LAND_PROFILE | scripts/pipeline/run_landing_and_profile.py |  |  |
| S_RUN_PROFILER | scripts/pipeline/run_profiler_agent.py |  |  |
| S_RUN_PLANNER | scripts/pipeline/run_planner.py |  |  |
| S_APPROVALS | scripts/pipeline/approvals.py (list show approve reject change finalize) |  |  |
| S_RUN_THROUGH_PLAN | scripts/pipeline/run_through_plan.py (landing |  |  |
| S_RUN_BRONZE | scripts/pipeline/run_bronze.py (approved spec -> Bronze |  |  |
| S_RESCORE | scripts/pipeline/rescore_spec.py (re-derive approvals after a policy change |  |  |
| S_SHOW_SPEC | scripts/pipeline/show_spec.py (compact spec view) |  |  |
| S_SEED_VAULT | scripts/vault/seed_llm_secret.sh |  |  |
| S_TEST_LLM | scripts/llm/test_llm.py |  |  |
| S_RENDER_KG | scripts/dev/render_knowledge_graph.py |  |  |
| S_RUN_DRIFT | scripts/pipeline/run_drift.py (detect drift | done |  |
| S_MAKE_DRIFT_DELIVERY | scripts/demo/make_drift_delivery.py (demo delivery with a renamed column | done |  |
| S_COMPARE_RUNS | scripts/pipeline/compare_runs.py (baseline vs candidate; EQUIVALENT or DIFFERENT; writes equivalence.json) | done |  |

## External services

| id | name | status | path / note |
|---|---|---|---|
| X_VAULT | HashiCorp Vault dev server (in-memory |  |  |
| X_FOUNDRY | Azure AI Foundry |  |  |
| X_POSTGRES | PostgreSQL 16 db pipelineiq_ops |  |  |
| X_AIRFLOW | Airflow 3.3.2 (LocalExecutor; stopped by default; DAGs in dags/ via AIRFLOW__CORE__DAGS_FOLDER from scripts/env.sh) |  |  |
| X_PRESIDIO | Presidio + spaCy en_core_web_sm |  |  |

## Decisions

| id | name | status | path / note |
|---|---|---|---|
| DEC_SILVER_PER_ENTITY | One generated Silver transform per entity; references use validated Silver of the referenced entity; platform masks PII before the transform; one primary reason by pack precedence |  |  |
| DEC_PLATFORM_STRPTIME | The platform derives Python strptime formats from the chrono spec formats; generated code never translates formats; a null or unparseable date never quarantines by itself |  |  |
| DEC_SAME_FAILURE_RETEST | Same failing assertion after two heals -> regenerate the tests once (blind) before the gate; passing entities withdraw stale SILVER gates |  |  |
| DEC_VALID_TIMESTAMP | Rule type valid_timestamp (null or later than the record's load_ts) for every BAD_TIMESTAMP rule |  |  |
| DEC_SCHEMA_FLAG_BRONZE_UNION | SCHEMA_MAPPED depends only on which column the value came from; Bronze holds the union of a source's columns |  |  |
| DEC_GOLD_DECLARATIVE | Gold is declared in the rule pack (calendar |  |  |
| DEC_MASK_PACK_VOCABULARY | NER hits made only of the pack's entity/field-name words are not personal data |  |  |
| DEC_SHARED_STAGE_LOOP | Silver and Gold share one generate-test-heal loop parameterised by a Stage (agents |  |  |
| DEC_MASK_CODE | Masking is deterministic code |  |  |
| DEC_JSON_PROTOCOL | Plain JSON tool protocol |  |  |
| DEC_IDS | Agents answer with ids (T##/C###/S###) |  |  |
| DEC_SIGNALS | Signal accounting - every signal becomes a finding or a reasoned dismissal |  |  |
| DEC_CONFIDENCE_CODE | Confidence computed by code |  |  |
| DEC_CODE_BOOKKEEPING | Code links transformations to decisions and marks absent fields; the agent only maps and decides |  |  |
| DEC_TRUSTED_STATIC | Pack-authored static text (domain brief |  |  |
| DEC_DEV_VAULT | Dev-mode Vault |  |  |
| DEC_BUILD_VS_RUNTIME_AGENTS | Coding assistants are used only at build time to write the platform; the runtime agents that generate loaders and transforms live inside the product code and run under its gates |  |  |
| DEC_EVOLVE_FROM_PARENT | Registry lookup = exact fingerprint reuse |  |  |
| DEC_DRIFT_DETERMINISTIC | Drift detection |  |  |

## Build steps

| id | name | status | path / note |
|---|---|---|---|
| STEP_1 | Step 1 platform runtime | done |  |
| STEP_2 | Step 2 ops store landing profile masking | done |  |
| STEP_3 | Step 3-3d agents guarded LLM profiler | done |  |
| STEP_4 | Step 4 planner spec confidence approvals | done | built and tested; first real run pending |
| STEP_5 | Step 5 generate-test-heal loop | done | built and tested with a fake LLM; first real run pending |
| STEP_6 | Step 6 policy and flag semantics | done | 6d fixed date handling after real runs; full real Silver run pending |
| STEP_7 | Step 7 ledger evaluator gold DAG UI | pending |  |
| STEP_9 | Step 9 Airflow DAG | done | built and tested; first real DAG run pending |
| STEP_10 | Step 10 schema drift detection and self-healing evolution | built | fake-LLM tested; first real drift run pending |
