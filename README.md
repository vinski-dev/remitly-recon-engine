# Remitly Reconciliation Insights & Analytics Engine (`remitly-recon-engine`)

[![dbt & Reconciliation CI](https://github.com/vinski-dev/remitly-recon-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/vinski-dev/remitly-recon-engine/actions/workflows/ci.yml)

End-to-end cross-border payment lifecycle and double-entry accounting ledger reconciliation platform built with **PostgreSQL 16**, **dbt Core**, **Python 3.11**, **Apache Airflow 2.10**, and **Streamlit**.

---

## 1. Key Capabilities

- **Idempotent Ingestion & Dead-Letter Quarantine:** Deterministic batch loader (`ingestion/load_raw_batches.py`) with batch-level idempotency (`raw.ingestion_batches`), SHA-256 record hashing, and automatic Dead Letter Queue isolation (`raw.quarantine_records`) for malformed webhook events.
- **Production Chaos Simulation:** Synthetic cross-border remittance generator (`USD-PHP`, `GBP-INR`, `USD-MXN` across 6 payout partners) injecting 6 realistic failure modes: duplicate webhook retries, out-of-order terminal reversals, UTC midnight settlement cutoff lags, partner principal under-postings, holiday corridor surges, and corrupt DLQ payloads.
- **Multi-Grain dbt Medallion Modeling:** Clean separation across `staging` (deduplicated views), `intermediate` (lifecycle state machine & pre-aggregated `FULL OUTER JOIN` reconciliation spine), and `marts` (enforced model contracts on Kimball facts & break triage tables).
- **Tiered Data Quality & Accounting Gates:** Distinguishes blocking **Tier-1** accounting invariants (`debit - credit = $0.00` zero-sum balance and `$0.01` penny-level settlement parity) from non-blocking **Tier-2** operational alerts (UTC cutoff shifts and `>2.5x` 7-day rolling corridor volume spikes).
- **Thin Apache Airflow Orchestration:** Containerized `LocalExecutor` stack (`docker-compose.yml`) with an isolated dbt virtualenv (`/opt/airflow/recon_venv`), deterministic `{{ ds }}` / `{{ ds_nodash }}` backfill macros, staging fail-fast gates, and `TriggerRule.ONE_FAILED` break digest routing.
- **Interactive Executive & Triage Dashboard:** Real-time Streamlit app (`dashboard/app.py`) surfacing settled volume KPIs, rolling 7-day corridor spike detection, and filterable Tier-1/Tier-2 discrepancy queues.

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
| **Marts** | `marts.audit_recon_breaks` | Table | `transfer_id` | Actionable break queue classified into `TIER_1_CRITICAL_BREAK` and `TIER_2_TIMING_EXPLAINED` |
| **Marts** | `marts.mart_corridor_daily_health` | Table | `corridor, settled_date_utc` | Daily settled volume, fee revenue, and `>2.5x` trailing 7-day spike detector |

### Injected Production Failure Modes

| # | Failure Mode | Injected Behavior | Expected Pipeline Handling |
| :- | :--- | :--- | :--- |
| **1** | Duplicate webhook retries | ~2% of `completed` events re-arrive `+120s` later | Deduplicated cleanly in `stg_payment_events` |
| **2** | Terminal reversals | ~5% of settled transfers reverse `+2h` later with contra D/C lines | Resolved to `reversed` (`$0.00` expected & actual net principal) |
| **3** | UTC midnight cutoff lag | ~3% initiated `23:50–23:58 UTC` Day *N*, settled `00:02–00:35 UTC` Day *N+1* | Tagged `2_TIMING_CUTOFF_SHIFT` (`TIER_2_TIMING_EXPLAINED`) |
| **4** | Partner under-posting break | ~0.6% of settled transfers post `$5.00–$25.00` short in ledger | Flagged `1_PARTNER_UNDERPOSTING_OR_FX_BREAK` & blocks `assert_settled_parity` |
| **5** | Corridor holiday surge | `3.2x` volume multiplier on `USD-PHP` (Day 9) | Flagged `is_volume_spike_alert = TRUE` in `mart_corridor_daily_health` |
| **6** | Corrupt / negative payloads | Null `corridor` / `transfer_id` or `send_amount <= 0` | Isolated pre-load in `raw.quarantine_records` |

---

## 4. Tiered Data Quality & Database Governance

- **47 Automated dbt Tests:**
  - **Source & Staging Gates (`11` tests):** `not_null`, `unique`, and `accepted_values` enforced before marts refresh.
  - **Mart Contracts & Zero-Sum Invariant (`35` tests):** Enforced YAML data-type contracts plus `tests/assert_ledger_zero_sum.sql` (`ABS(SUM(signed_amount_usd)) = 0.00` per `transfer_id`).
  - **Settlement Parity Gate (`1` blocking test):** `tests/assert_settled_parity.sql` fails loudly whenever `severity_tier = 'TIER_1_CRITICAL_BREAK'` rows exist (`> $0.01` variance), preventing silent accounting close on understated partner settlements.
- **Sandboxed Read-Only Database Role (`recon_agent_readonly`):** Provisioned in `sql/ddl/01_init_schemas_and_roles.sql` with `SELECT`-only privileges and `statement_timeout = '15s'` to prevent runaway queries or accidental mutations from downstream dashboards and agents.

---

## 5. AI Data Engineering Skills & Local Visual Reports (`.ai-reports/`)

This repository integrates read-only AI Data Engineering diagnostic skills that inspect live PostgreSQL tables, dbt artifacts (`manifest.json`, `run_results.json`), and Airflow run metadata to generate self-contained local HTML reports inside `.ai-reports/` (gitignored by default so raw diagnostics stay local):

| Skill | Generated Local Report | What It Audits & Produces |
| :--- | :--- | :--- |
| **`profile`** | `.ai-reports/profile.html` | Profiles `raw.*` tables before contract/pipeline changes: row/column counts, formats, duplicate natural keys, `_record_hash` behavior, FK orphans, daily gaps/surges, masked PII (`sender_id_hash`, `recipient_account_hash`), `_staging__sources.yml` metadata drift, and a copyable contract/pipeline spec. |
| **`reconcile`** | `.ai-reports/reconcile.html` | Performs read-only step-down reconciliation between `marts.fct_transfers` and `marts.fct_ledger_entries` (and naive `raw.payment_events`), slicing by status, corridor/partner, and UTC date (`initiated` vs. `settled`) down to individual row proofs and `$0.00` unexplained residual. |
| **`quality`** | `.ai-reports/quality.html` | Audits Airflow & dbt run outcomes, all 52 checks layer-by-layer, 11-day check heatmap, quarantined DLQ payloads, physical rebuild vs. content freshness lag, alert-fatigue warnings, negative-test coverage gaps, and `safe to use` / `use with care` / `do not use` verdicts per table. |
| **`contract` / `metadata` / `impact` / `incident` / `toolkit`** | `.ai-reports/<skill>.html` | Supported companion workflows for formalizing source SLAs, syncing column catalogs, analyzing downstream lineage blast radius, triaging failed DAG runs, and building the project documentation site. |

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
> **Note:** `46/47` dbt tests pass; `assert_settled_parity` intentionally fails on the injected Tier-1 partner under-posting rows to demonstrate blocking accounting-close protection.

### 4. Launch the Streamlit Insights Dashboard
```powershell
streamlit run dashboard\app.py --server.port 8501
```
Open **http://localhost:8501**.

### 5. Launch Apache Airflow Orchestration (Docker Compose)
```powershell
docker compose up --build -d
```
- **Airflow Web UI:** **http://localhost:8081** (default credentials: `admin` / `admin`; override port via `AIRFLOW_PORT` in `.env`).
- **DAG:** `remitly_daily_reconciliation` (`airflow/dags/remitly_recon_dag.py`).

---

## 7. Testing, Linting & CI/CD

Run the local verification suite before opening a pull request:

```powershell
# Python unit & Airflow DAG static governance tests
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
├── .ai-reports/           # Local-only visual HTML reports (profile, quality, reconcile; gitignored)
├── .github/workflows/     # GitHub Actions CI (Postgres 16 + dbt + SQLFluff + Airflow DagBag)
├── airflow/
│   ├── Dockerfile         # Airflow 2.10.5 + isolated /opt/airflow/recon_venv for dbt
│   └── dags/              # Thin deterministic DAG (remitly_daily_reconciliation)
├── ai_triage_agent/       # [Roadmap] Read-only LLM break investigator & golden eval harness
├── dashboard/             # Streamlit executive & break-triage web application
├── dbt_project/           # Staging views, intermediate reconciliation logic, enforced marts & tests
├── ingestion/             # Chaos remittance generator & idempotent batch/DLQ loader
├── sql/                   # PostgreSQL role/schema/raw DDL & idempotent bootstrap module
└── tests/                 # Pytest unit tests for ingestion idempotency & Airflow DAG governance
```

### Roadmap
- [ ] **Sandboxed AI Triage Agent (`ai_triage_agent/`):** Implement the read-only root-cause investigator (`recon_agent_readonly`) and benchmark evaluation harness (`golden_eval_dataset.json`) with Human-in-the-Loop approval prior to ledger adjustment entries.
- [ ] **Batch Sequence Offset & Multi-Currency FX Normalization:** Offset simulator `txn_counter` by `base_date` across incremental runs and convert `GBP` principal via spot FX prior to USD ledger booking.
- [ ] **Negative dbt Unit Tests:** Add synthetic failure fixtures for `assert_ledger_zero_sum` and `accepted_values` contracts.
