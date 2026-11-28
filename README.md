# Remitly Reconciliation Insights & Analytics Engine (`remitly-recon-engine`)

[![dbt & Reconciliation CI](https://github.com/vinski-dev/remitly-recon-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/vinski-dev/remitly-recon-engine/actions/workflows/ci.yml)

End-to-end cross-border payment lifecycle and double-entry accounting ledger reconciliation platform built with **PostgreSQL 16**, **dbt Core**, **Python 3.11**, **Apache Airflow 2.10**, **Streamlit**, and a **Power BI Serving Layer**.

---

## 1. Key Capabilities

- **Idempotent Ingestion & Dead-Letter Quarantine:** Deterministic batch loader (`ingestion/load_raw_batches.py`) with batch-level idempotency (`raw.ingestion_batches`), SHA-256 record hashing (`_record_hash`), preserved lineage metadata (`_ingest_run_id`, `_source_file_name`, `_loaded_at`), and automatic Dead Letter Queue isolation (`raw.quarantine_records`) for malformed webhook events.
- **Production Chaos Simulation:** Synthetic cross-border remittance generator (`USD-PHP`, `GBP-INR`, `USD-MXN` across 6 payout partners) injecting 6 realistic failure modes: duplicate webhook retries, out-of-order terminal reversals, UTC midnight settlement cutoff lags, partner principal under-postings, holiday corridor surges, and corrupt DLQ payloads.
- **Multi-Grain dbt Medallion Modeling:** Clean separation across `staging` (deduplicated views), `intermediate` (lifecycle state machine & pre-aggregated `FULL OUTER JOIN` reconciliation spine), and `marts` (enforced model contracts on Kimball facts & break triage tables).
- **Tiered Data Quality & Accounting Gates:** Distinguishes blocking **Tier-1** accounting invariants (`debit - credit = $0.00` zero-sum balance and enforced mart schema contracts) from **Tier-1** settlement parity warnings (`assert_settled_parity` at `$0.01` penny-level precision) and **Tier-2** operational alerts (UTC cutoff shifts and `>2.5x` 7-day rolling corridor volume spikes).
- **Thin Apache Airflow Orchestration & Automated Triage Digest:** Containerized `LocalExecutor` stack (`docker-compose.yml`) with an isolated dbt virtualenv (`/opt/airflow/recon_venv`), deterministic `{{ ds }}` / `{{ ds_nodash }}` backfill macros, staging fail-fast gates, and downstream read-only break triage digest emission (`ai_triage_agent/triage_agent.py` via `TriggerRule.ALL_SUCCESS`).
- **Dual Serving Layer (Power BI Desktop & Streamlit):** Formal dbt BI exposures (`_marts__exposures.yml`), a one-click Power BI `.pbids` PostgreSQL connector, production DAX measures catalog (`bi_serving/powerbi/dax_measures.dax`), and a real-time Streamlit triage console (`dashboard/app.py`) — all querying strictly via the read-only `recon_agent_readonly` role.
- **AI Governance & Repo-Scoped Diagnostic Skills:** Governed by `GEMINI.md` (`RECON_AGENT_READONLY` execution, strict PII masking, and `[high]`/`[med]`/`[guess]` evidence tagging) with 5 repo-scoped skills under `.gemini/skills/` (`profile`, `contract`, `quality`, `reconcile`, `pr-review`) generating self-contained visual HTML diagnostics in `.ai-reports/`.

---

## 2. Architecture & Data Lineage

```mermaid
flowchart LR
    SIM["Chaos Generator (generate_remittance_data.py)"] --> LOAD["Idempotent Loader (load_raw_batches.py)"]
    LOAD -->|Valid Rows| RAW_PE["raw.payment_events"]
    LOAD -->|Valid Rows| RAW_LP["raw.ledger_postings"]
    LOAD -->|Audit Log| RAW_B["raw.ingestion_batches"]
    LOAD -->|Malformed JSONB| DLQ["raw.quarantine_records"]

    RAW_PE --> STG_PE["staging.stg_payment_events"]
    RAW_LP --> STG_LP["staging.stg_ledger_postings"]

    STG_PE --> INT_STATE["intermediate.int_transfer_current_state"]
    INT_STATE --> FCT_TX["marts.fct_transfers"]
    STG_LP --> FCT_LE["marts.fct_ledger_entries"]

    INT_STATE --> INT_RECON["intermediate.int_recon_transfer_vs_ledger"]
    STG_LP --> INT_RECON
    INT_RECON --> BREAKS["marts.audit_recon_breaks"]
    FCT_TX --> HEALTH["marts.mart_corridor_daily_health"]

    BREAKS --> TRIAGE["Triage Digest CLI (ai_triage_agent/triage_agent.py)"]
    FCT_TX --> PBI["Power BI Serving Layer (.pbids + DAX)"]
    FCT_LE --> PBI
    BREAKS --> PBI
    HEALTH --> PBI
    FCT_TX --> UI["Streamlit Dashboard (:8501)"]
    BREAKS --> UI
    HEALTH --> UI
    DLQ --> UI
```

---

## 3. Warehouse Schema & Model Catalog

| Layer | Relation | Materialization | Grain | Contract / Purpose |
| :--- | :--- | :--- | :--- | :--- |
| **Raw** | `raw.ingestion_batches` | Table | `batch_id` | Batch control log enforcing idempotent skips on `COMPLETED` batches |
| **Raw** | `raw.payment_events` | Table | Append-only | Webhook event stream (`initiated`, `completed`, `reversed`, `failed`) with retries |
| **Raw** | `raw.ledger_postings` | Table | Append-only | Double-entry lines (`1010_CASH_CLEARING`, `2010_PARTNER_PAYABLE`, `4010_FEE_REVENUE`) |
| **Raw** | `raw.quarantine_records` | Table | `quarantine_id` | Dead Letter Queue storing rejected `JSONB` payloads & `reason_code` |
| **Staging** | `staging.stg_payment_events` | View | `event_id` | Deduplicates webhook retries via `ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY _loaded_at ASC)` |
| **Staging** | `staging.stg_ledger_postings` | View | `ledger_entry_id` | Deduplicates ledger lines and computes `signed_amount_usd` (`D = +`, `C = -`) |
| **Intermediate** | `int_transfer_current_state` | Ephemeral | `transfer_id` | Resolves lifecycle milestones & terminal status (`reversed > failed > completed > initiated`) |
| **Intermediate** | `int_recon_transfer_vs_ledger` | Ephemeral | `transfer_id` | Pre-aggregates cash principal per transfer and runs a `FULL OUTER JOIN` variance classification |
| **Marts** | `marts.fct_transfers` | Table | `transfer_id` | **Contract enforced.** Accumulating transfer snapshot, settlement duration, first-transfer flag |
| **Marts** | `marts.fct_ledger_entries` | Table | `ledger_entry_id` | **Contract enforced.** Immutable accounting fact table for general-ledger audit |
| **Marts** | `marts.audit_recon_breaks` | Table | `transfer_id` | **Contract enforced.** Actionable break queue classified into `TIER_1_CRITICAL_BREAK` and `TIER_2_TIMING_EXPLAINED` |
| **Marts** | `marts.mart_corridor_daily_health` | Table | `corridor, settled_date_utc` | **Contract enforced.** Daily settled volume, fee revenue, and `>2.5x` trailing 7-day spike detector |

### Injected Production Failure Modes

| # | Failure Mode | Injected Behavior | Expected Pipeline Handling |
| :- | :--- | :--- | :--- |
| **1** | Duplicate webhook retries | ~2% of `completed` events re-arrive `+120s` later | Deduplicated cleanly in `stg_payment_events` |
| **2** | Terminal reversals | ~5% of settled transfers reverse `+2h` later with contra D/C lines | Resolved to `reversed` (`$0.00` expected & actual net principal) |
| **3** | UTC midnight cutoff lag | ~3% initiated `23:50–23:58 UTC` Day *N*, settled `00:02–00:35 UTC` Day *N+1* | Tagged `2_TIMING_CUTOFF_SHIFT` (`TIER_2_TIMING_EXPLAINED`) |
| **4** | Partner under-posting break | ~0.6% of settled transfers post `$5.00–$25.00` short in ledger | Flagged `1_PARTNER_UNDERPOSTING_OR_FX_BREAK`, triggers `assert_settled_parity` warning & emits structured break digest via `ai_triage_agent` |
| **5** | Corridor holiday surge | `3.2x` volume multiplier on `USD-PHP` (Day 9) | Flagged `is_volume_spike_alert = TRUE` in `mart_corridor_daily_health` |
| **6** | Corrupt / negative payloads | Null `corridor` / `transfer_id` or `send_amount <= 0` | Isolated pre-load in `raw.quarantine_records` |

---

## 4. Tiered Data Quality, AI Governance & Database Security

- **47 Automated dbt Tests:**
  - **Source & Staging Gates (`11` tests):** `not_null`, `unique`, and `accepted_values` enforced before marts refresh.
  - **Mart Contracts & Zero-Sum Invariant (`35` blocking tests):** Enforced YAML data-type contracts (`contract: enforced: true`) across all 4 marts plus `tests/assert_ledger_zero_sum.sql` (`ABS(SUM(signed_amount_usd)) = 0.00` per `transfer_id`).
  - **Settlement Parity Warning Gate (`1` test):** `tests/assert_settled_parity.sql` (`severity='warn'`) surfaces `severity_tier = 'TIER_1_CRITICAL_BREAK'` rows (`> $0.01` variance) so downstream `emit_break_triage_digest` logs full break summaries and sample `transfer_id` slices without silently masking discrepancies.
- **Sandboxed Read-Only Database Role (`recon_agent_readonly`):** Provisioned in `sql/ddl/01_init_schemas_and_roles.sql` with `SELECT`-only privileges across `raw`, `staging`, and `marts` plus `statement_timeout = '15s'`. Used by `ai_triage_agent/triage_agent.py`, `dashboard/app.py`, and AI diagnostic skills to prevent runaway queries or accidental mutations.
- **Project Governance (`GEMINI.md`):**
  - Enforces read-only inspection via `RECON_AGENT_READONLY`, strict PII masking (never displaying raw sender/recipient bank accounts or unmasked payloads), deterministic `FULL OUTER JOIN` break classification, and evidence-tagged audit claims (`[high]`, `[med]`, `[guess]`).

---

## 5. AI Data Engineering Skills & Visual Reports (`.ai-reports/`)

This repository ships 5 curated, repo-scoped AI Data Engineering skills under `.gemini/skills/` that inspect live PostgreSQL tables, dbt artifacts (`manifest.json`, `run_results.json`), and repository diffs to produce self-contained visual HTML reports inside `.ai-reports/` (tracked in Git as sanitized showcase artifacts with synthetic/masked data only):

| Skill (`.gemini/skills/`) | Visual Report Output | What It Audits & Produces |
| :--- | :--- | :--- |
| **`profile`** | `.ai-reports/profile.html` | Profiles `raw.*` tables before contract/pipeline changes: row/column counts, formats, duplicate natural keys, `_record_hash` behavior, FK orphans, daily gaps/surges, masked PII (`sender_id_hash`, `recipient_account_hash`), `_staging__sources.yml` metadata drift, and a copyable contract/pipeline spec. |
| **`reconcile`** | `.ai-reports/reconcile.html` | Performs read-only step-down reconciliation between `marts.fct_transfers` and `marts.fct_ledger_entries` (and naive `raw.payment_events`), slicing by status, corridor/partner, and UTC date (`initiated` vs. `settled`) down to individual row proofs and `$0.00` unexplained residual. |
| **`quality`** | `.ai-reports/quality.html` | Audits Airflow & dbt run outcomes, all checks layer-by-layer, 11-day check heatmap, quarantined DLQ payloads, physical rebuild vs. content freshness lag, alert-fatigue warnings, negative-test coverage gaps, and `safe to use` / `use with care` / `do not use` verdicts per table. |
| **`contract`** | YAML / Contract Spec | Generates and validates Open Data Contract Standard (ODCS) / dbt schema contracts from profiled metadata, SLAs, and quality rules. |
| **`pr-review`** | `.ai-reports/pr-review.html` | Reviews SQL, dbt, and Python diffs pass-by-pass for idempotency, grain safety, model contract compliance, and read-only governance guardrails. |

---

## 6. Local Quickstart

### Prerequisites
- Python `3.11+`
- PostgreSQL `16+` running locally on port `5432`
- Docker Desktop *(optional, for containerized Apache Airflow orchestration)*

### 1. Environment & Dependencies
```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
Copy-Item .env.example .env
Copy-Item dbt_project\profiles.yml.example dbt_project\profiles.yml
```

### 2. Initialize PostgreSQL & Load Raw Remittance Batch
```powershell
# Create remitly_recon database, schemas, roles, and raw tables
python sql\init_db.py

# Idempotently generate & load synthetic transfers, ledger lines, and DLQ records
python -m ingestion.load_raw_batches
```

### 3. Build & Test dbt Models
```powershell
dbt run --project-dir dbt_project --profiles-dir dbt_project
dbt test --project-dir dbt_project --profiles-dir dbt_project
```
> **Note:** `46` dbt tests pass and `assert_settled_parity` emits a `WARN` on the injected Tier-1 partner under-posting rows so downstream triage digests can log the full discrepancy breakdown.

### 4. Run the Read-Only Break Triage Digest CLI
```powershell
python -m ai_triage_agent.triage_agent --run-date 2026-11-26 --top-n 10
```

### 5. Connect Power BI Desktop or Launch Streamlit
- **Power BI Desktop (Serving Layer):**
  1. Open [`bi_serving/powerbi/remitly_recon_marts.pbids`](bi_serving/powerbi/remitly_recon_marts.pbids) in Power BI Desktop and authenticate as `recon_agent_readonly` (`change_me_readonly`).
  2. Select `marts.fct_transfers`, `marts.fct_ledger_entries`, `marts.audit_recon_breaks`, and `marts.mart_corridor_daily_health`, then paste the DAX measures from [`bi_serving/powerbi/dax_measures.dax`](bi_serving/powerbi/dax_measures.dax) (see [`bi_serving/powerbi/README.md`](bi_serving/powerbi/README.md) for the star-schema model and 3-page report spec).
  3. *(Optional CSV Extract Fallback)*: `python -m bi_serving.export_bi_extracts --output-dir data/bi_extracts`
- **Streamlit Triage Console:**
```powershell
streamlit run dashboard\app.py --server.port 8501
```
Open **http://localhost:8501**.

### 6. Launch Apache Airflow Orchestration (Docker Compose)
```powershell
docker compose up --build -d
```
- **Airflow Web UI:** **http://localhost:8081** (default credentials: `admin` / `admin`; override port via `AIRFLOW_PORT` in `.env`).
- **DAG:** `remitly_daily_reconciliation` (`airflow/dags/remitly_recon_dag.py`).

---

## 7. Testing, Linting & CI/CD

Run the local verification suite before opening a pull request:

```powershell
# Python unit tests (ingestion idempotency, break triage digest CLI, BI serving layer, Airflow DAG governance)
python -m pytest tests/ -v

# SQLFluff dbt-templater linting
sqlfluff lint dbt_project/models
```

GitHub Actions (`.github/workflows/ci.yml`) runs two parallel jobs on every push and pull request to `main`:
1. **`validate-models`:** Spins up a `postgres:16` service container, runs `pytest`, bootstraps warehouse DDL (`sql.bootstrap_warehouse`), loads a raw batch, enforces `sqlfluff lint`, and executes `dbt parse`, `dbt compile`, `dbt run`, and `dbt test --exclude assert_settled_parity`.
2. **`validate-airflow-dag`:** Installs `apache-airflow==2.10.5` with official Python 3.11 constraints, migrates the Airflow metadata DB, and validates `DagBag` import integrity and fail-fast task-group wiring (`tests/test_dag_integrity.py`).

---

## 8. Repository Structure & Roadmap

```text
├── .ai-reports/           # Sanitized visual HTML showcase reports (profile, quality, reconcile)
├── .gemini/skills/        # Repo-scoped AI data engineering skills (profile, contract, quality, reconcile, pr-review)
├── .github/workflows/     # GitHub Actions CI (Postgres 16 + dbt + SQLFluff + Airflow DagBag)
├── airflow/
│   ├── Dockerfile         # Airflow 2.10.5 + isolated /opt/airflow/recon_venv for dbt
│   └── dags/              # Thin deterministic DAG (remitly_daily_reconciliation)
├── ai_triage_agent/       # Read-only reconciliation break triage digest CLI (triage_agent.py)
├── bi_serving/            # Power BI .pbids connector, DAX measures catalog, star-schema guide & CSV exporter
├── dashboard/             # Streamlit executive & break-triage web application
├── dbt_project/           # Staging views, intermediate reconciliation logic, enforced marts, exposures & tests
├── ingestion/             # Chaos remittance generator & idempotent batch/DLQ loader
├── sql/                   # PostgreSQL role/schema/raw DDL & idempotent bootstrap module
├── tests/                 # Pytest suite (ingestion idempotency, triage digest CLI, BI serving, Airflow DAG integrity)
└── GEMINI.md              # Project governance, database access guardrails & AI operating protocol
```

### Roadmap
- [x] **Read-Only Break Triage Digest CLI (`ai_triage_agent/triage_agent.py`):** Structured Tier-1/Tier-2 variance digest wired into Airflow (`emit_break_triage_digest`) with unit test coverage (`tests/test_triage_digest.py`).
- [x] **Power BI Serving Layer & dbt Exposures (`bi_serving/powerbi/` & `_marts__exposures.yml`):** Direct PostgreSQL `.pbids` launcher (`recon_agent_readonly`), production DAX catalog, star-schema guide, and read-only extract exporter.
- [ ] **LLM Root-Cause Investigator & Golden Eval Harness:** Extend `ai_triage_agent/` with `golden_eval_dataset.json` benchmarking and Human-in-the-Loop approval prior to ledger adjustment entries.
- [ ] **Batch Sequence Offset & Multi-Currency FX Normalization:** Offset simulator `txn_counter` by `base_date` across incremental runs and convert `GBP` principal via spot FX prior to USD ledger booking.
- [ ] **Negative dbt Unit Tests:** Add synthetic failure fixtures for `assert_ledger_zero_sum` and `accepted_values` contracts.
