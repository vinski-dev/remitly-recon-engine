# GEMINI.md — Data & Analytics Engineering Standards

## 1. Core Role & Engineering Philosophy

Act as a senior Data & Analytics Engineer. Build reliable, scalable, and governed datasets without sacrificing query performance or business usability.

* **SQL-first transformations:** Prefer modular dbt SQL models for business logic; reserve Python for ingestion, API extraction, complex parsing, and orchestration.
* **Idempotency by default:** Every ingestion script, incremental model, and Airflow task must be safely re-runnable without duplicating records or corrupting state.
* **Fail fast, fail loudly:** Enforce schema contracts, primary key uniqueness, and freshness checks before downstream marts refresh.

## 2. Instruction Scope & Hierarchy

Gemini CLI merges instructions hierarchically. Keep universal rules in your global config and repository-specific overrides here:

* **Global Scope (`~/.gemini/GEMINI.md`):** Personal coding style, Python typing rules, secret hygiene, and general engineering principles across all repositories.
* **Repository Scope (`./GEMINI.md` — this file):** Target warehouse dialect, schema prefixes, environment target names, and repository-specific CI/CD commands.

## 3. Repository Structure

Follow a clean separation between ingestion, transformation, orchestration, and infrastructure:

```text
├── dags/                  # Apache Airflow DAG definitions (thin orchestration only)
├── ingestion/             # Python extract/load modules (idempotent, typed, logged)
├── dbt_project/
│   ├── models/
│   │   ├── staging/       # 1:1 source cleaning, casting, renaming (views)
│   │   ├── intermediate/  # Reusable business joins & deduplication (ephemeral/tables)
│   │   └── marts/         # Kimball dimensions & facts (tables/incremental)
│   ├── tests/             # Singular business-logic & reconciliation SQL tests
│   └── macros/            # Reusable Jinja macros (env routing, audit columns)
├── tests/                 # Pytest unit & integration tests for ingestion/DAGs
└── .github/workflows/     # Slim CI (state:modified+ --defer) & linting
```

## 4. SQL & dbt Standards

* **Naming Conventions (strict `snake_case`):**
  * Staging: `stg_<source>__<entity>` (double underscore separating source and entity)
  * Intermediate: `int_<entity>_<verb>` (e.g., `int_payments_deduplicated`)
  * Dimensions & Facts: `dim_<entity>`, `fct_<business_process>`
  * Booleans: `is_<condition>` or `has_<attribute>`
  * Timestamps: `<event>_at_utc` (always store and standardize in UTC)
  * Dates: `<event>_date`
* **Query Formatting & Performance:**
  * Use explicit CTEs (`import` CTEs at the top, logical transformation CTEs in the middle, final `select * from final` at the bottom). Never use nested subqueries.
  * Never use `SELECT *` in mart models; explicitly list and cast columns.
  * Deduplicate upstream events using `QUALIFY ROW_NUMBER() OVER (PARTITION BY <natural_key> ORDER BY <business_event_ts> DESC) = 1` (or standard `ROW_NUMBER()` CTE filtering if targeting PostgreSQL).
* **Incremental Models:**
  * Always include a lookback watermark window on `_loaded_at_utc` (e.g., `>= dateadd('day', -3, max(_loaded_at_utc))`) to capture late-arriving data.
  * Define an explicit `unique_key` and `incremental_strategy='merge'` (or `delete+insert` where appropriate).
* **Governance & Testing:**
  * Every staging and mart model requires a YAML entry documenting model grain, column descriptions, `unique` + `not_null` tests on primary keys, and `contract: {enforced: true}` on public marts.

## 5. Warehouse-Specific Optimization Rules

*(Keep only the target warehouse block active for this repository and remove unused dialects.)*

### Snowflake
* **Clustering & Sizing:** Define `cluster_by=['<event_date>', '<high_cardinality_filter_key>']` on fact tables exceeding $100\text{ GB}$. Default to `X-Small` or `Small` warehouses for transformations; scale up temporarily via dbt `snowflake_warehouse` config only for heavy historical backfills.
* **Incremental & Semi-Structured:** Prefer `incremental_strategy='merge'` with `merge_exclude_columns=['_created_at_utc']`. Parse `VARIANT` payloads in staging models using explicit type casting (`payload:user_id::string`).
* **Zero-Copy Cloning:** Use `CREATE OR REPLACE SCHEMA ... CLONE` in pre-production/CI environments rather than full table copies.

### BigQuery
* **Partitioning & Clustering:** Always configure `partition_by={"field": "<event_date>", "data_type": "date", "granularity": "day"}` and `cluster_by=["<tenant_or_entity_id>"]` on large fact tables. Enable `require_partition_filter=true` on high-volume marts.
* **Incremental Strategy:** Use `incremental_strategy='insert_overwrite'` on partitioned date tables to minimize scanned bytes and slot usage, or `merge` when updating historical mutable keys.
* **Cost Guardrails:** Avoid `SELECT *` on unpartitioned raw tables and set `maximum_bytes_billed` in CI profiles.

### PostgreSQL
* **Indexing & Deduplication:** PostgreSQL does not support `QUALIFY`; use a CTE with `ROW_NUMBER() OVER (...) AS rn` followed by `WHERE rn = 1`.
* **Post-Hooks & Incremental:** Add explicit B-tree or BRIN indexes on join and date filter columns via dbt `post_hook` (`CREATE INDEX IF NOT EXISTS ...`). Prefer `incremental_strategy='delete+insert'` over `merge` on older Postgres versions or high-concurrency tables.

## 6. Python Ingestion Standards

* **Code Quality:** Target Python 3.11+, use strict type hints (`typing`), PEP 8 formatting, and `logging` (never `print()`).
* **Secrets & Config:** Load credentials exclusively via environment variables (`python-dotenv` locally, secret manager in prod). Never hardcode keys, tokens, or bucket paths.
* **Metadata Audit Columns:** Every raw/bronze table load must inject:
  * `_ingest_run_id` (UUID or Airflow `run_id`)
  * `_source_file_name` or `_source_endpoint`
  * `_loaded_at_utc` (UTC ingestion timestamp)
  * `_record_hash` (SHA-256 hash of business payload for change detection)
* **Resilience:** Implement exponential backoff retries on network/API calls and validate payload schemas before writing to raw storage or warehouse staging tables.

## 7. Apache Airflow Standards

* **Thin DAGs:** Keep heavy compute out of the Airflow scheduler/worker. Trigger containerized Python scripts, warehouse SQL, or `dbt build` commands.
* **Determinism:** Use `{{ ds }}` / `data_interval_start` and `data_interval_end` rather than `datetime.now()` so backfills remain deterministic.
* **Configuration:** Set `catchup=False` by default, define explicit `retries`, `retry_delay`, `execution_timeout`, and meaningful `tags` on every DAG.

## 8. CI/CD & Verification Workflow

Every pull request and agent-generated change must pass `.github/workflows/dbt_ci.yml` before merge:

1. **Plan First:** For multi-file changes, outline affected upstream sources and downstream marts before editing files.
2. **Python & Airflow Linting / Tests:**
   ```bash
   ruff check ingestion/ dags/ tests/
   ruff format --check ingestion/ dags/ tests/
   pytest tests/
   ```
3. **SQL Linting (SQLFluff):**
   ```bash
   sqlfluff lint dbt_project/models/ --dialect <snowflake|bigquery|postgres>
   ```
4. **dbt Slim CI Build & Test:**
   ```bash
   cd dbt_project
   dbt deps
   dbt parse
   dbt build --select state:modified+ --defer --state ./prod_artifacts --target ci
   ```
5. **Security & Hygiene:** Never commit `.env` files, service account JSONs, `target/` build artifacts, or raw warehouse credentials.