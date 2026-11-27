# Project Context: remitly-recon-engine

Automated cross-border remittance reconciliation engine comparing payment processor events against core ledger postings across corridors (e.g., `USD-PHP`), paired with a Streamlit health and break triage dashboard.

## Repository Layout & Execution Rules
- **dbt Project Root:** `dbt_project/` — always pass `--project-dir dbt_project` (or `cd dbt_project`) when running `dbt` commands.
- **Ingestion & DDL:** Python 3.11+ loaders and PostgreSQL DDL scripts (`raw.ingestion_batches`, `raw.payment_events`, `raw.ledger_postings`).
- **Observability Dashboard:** `dashboard/app.py` — Streamlit health and break triage UI; never replace with static HTML dumps.
- **Curated Project Skills:** `.gemini/skills/` contains the 5 repo-scoped skills (`profile`, `contract`, `quality`, `reconcile`, `pr-review`).
- **Local Visual Skill Reports:** Write all skill-generated HTML reports (`profile.html`, `reconcile.html`, `quality.html`, `pr-review.html`) strictly to `.ai-reports/` at the repository root (tracked in Git as sanitized showcase artifacts; synthetic/masked data only). Never write HTML files to the repo root, `dbt_project/`, or `dashboard/`.

## Database & Access Guardrails
- **Engine & Schemas:** PostgreSQL (`raw` -> `staging` -> `marts` via custom `generate_schema_name` macro; source defined as `raw_remittance`).
- **Read-Only AI & Dashboard Inspection:** Execute all profiling, quality, reconciliation, and Streamlit queries using the `RECON_AGENT_READONLY` role. Never connect as `recon_admin` or execute `INSERT`, `UPDATE`, `DELETE`, or DDL against raw or mart tables during analysis.
- **Schema Permissions:** Whenever adding new models in `staging` or `marts`, ensure `GRANT SELECT` on the schema and tables is preserved for `RECON_AGENT_READONLY`.
- **PII & Masking:** Never display unmasked sender/recipient identifiers, bank account numbers, or raw payloads in terminal summaries or `.ai-reports/` HTML outputs.

## Ingestion, Modeling & Reconciliation Standards
- **Idempotent Ingestion:** Preserve audit and lineage metadata (`_ingest_run_id`, `_source_file_name`, `_loaded_at_utc`, `_record_hash`) across ingestion and staging layers so re-runs never duplicate events.
- **Core Contracted Marts:** `fct_transfers`, `fct_ledger_entries`, `audit_recon_breaks`, and `mart_corridor_daily_health` enforce dbt model contracts (`contract: enforced: true`) and explicit column types.
- **Tier-1 Break Classification:** Preserve deterministic `FULL OUTER JOIN` matching between payment events and ledger postings; never mask discrepancies or classify breaks as rounding differences without surfacing the underlying `transfer_id` slices (such as `TIER_1_CRITICAL_BREAK`).
- **Verification Before Completion:** Validate any dbt model or macro change with `dbt build --project-dir dbt_project --select state:modified+ --defer` and confirm Tier-1 reconciliation tests pass.

## Agent Operating & Skill Protocol
- **Evidence Tagging:** Tag every audit or root-cause claim with `[high]` (verified in SQL/code), `[med]` (strong inference), or `[guess]` (unverified—offer to check).
- **Approval Gates:** Present a concise plan and wait for confirmation before modifying schemas, SQL models, or ingestion scripts; never run `git push` without explicit approval.
- **Repo-Scoped Skills (`.gemini/skills/`):**
  - `profile`: Profile raw source tables (`raw_remittance`) for grain, nulls, gaps, and masked PII before modeling.
  - `contract`: Generate or validate source and mart schema contracts from profiled metadata.
  - `quality`: Assess daily dbt test results, stale models, and readiness verdicts (`mart_corridor_daily_health`).
  - `reconcile`: Drill down into `audit_recon_breaks` variance slices (`USD-PHP`, settlement lag, missing postings) until unexplained variance reaches zero.
  - `pr-review`: Review SQL/dbt/Python diffs pass-by-pass for idempotency, grain safety, and contract compliance.