"""
Thin Apache Airflow DAG orchestrating Remitly cross-border payment & ledger reconciliation.

Design Standards (per GEMINI.md):
- Thin orchestration only: zero warehouse queries or heavy Python imports at parse time.
- Deterministic backfills: parameterized exclusively with Airflow logical date macros
  (`{{ ds }}`, `{{ ds_nodash }}`, `{{ data_interval_start }}`, `{{ data_interval_end }}`).
- Fail fast, fail loudly: enforces staging source/contract tests prior to refreshing marts,
  and separates Tier-1 blocking accounting invariants from downstream break triage.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone

from airflow.models.dag import DAG
from airflow.operators.bash import BashOperator
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule

PROJECT_ROOT = os.getenv("RECON_PROJECT_ROOT", "/opt/airflow/project")
RECON_VENV_BIN = os.getenv("RECON_VENV_BIN", "/opt/airflow/recon_venv/bin")
PYTHON_BIN = f"{RECON_VENV_BIN}/python" if RECON_VENV_BIN else "python"
DBT_BIN = f"{RECON_VENV_BIN}/dbt" if RECON_VENV_BIN else "dbt"
DBT_PROJECT_DIR = f"{PROJECT_ROOT}/dbt_project"
DBT_PROFILES_DIR = os.getenv("DBT_PROFILES_DIR", DBT_PROJECT_DIR)

TASK_ENV = {
    "POSTGRES_HOST": os.getenv("POSTGRES_HOST", "host.docker.internal"),
    "POSTGRES_PORT": os.getenv("POSTGRES_PORT", "5432"),
    "POSTGRES_DB": os.getenv("POSTGRES_DB", "remitly_recon"),
    "POSTGRES_USER": os.getenv("POSTGRES_USER", "recon_admin"),
    "POSTGRES_PASSWORD": os.getenv("POSTGRES_PASSWORD", "change_me_local_dev"),
    "PYTHONPATH": PROJECT_ROOT,
}

DEFAULT_ARGS = {
    "owner": "data-platform-recon",
    "depends_on_past": False,
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=30),
}

with DAG(
    dag_id="remitly_daily_reconciliation",
    description="End-to-end idempotent remittance ingestion, multi-grain dbt marts, and Tier-1/Tier-2 parity gates.",
    schedule="0 1 * * *",  # Daily at 01:00 UTC after 00:00 UTC settlement cutoff
    start_date=datetime(2026, 11, 16, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["remitly", "reconciliation", "dbt", "ledger", "tier-1"],
    doc_md=__doc__,
) as dag:
    ensure_warehouse_schemas = BashOperator(
        task_id="ensure_warehouse_schemas",
        env=TASK_ENV,
        bash_command=f"cd {PROJECT_ROOT} && {PYTHON_BIN} -m sql.bootstrap_warehouse",
    )

    ingest_raw_remittance_batch = BashOperator(
        task_id="ingest_raw_remittance_batch",
        env={
            **TASK_ENV,
            "INGEST_RUN_ID": "{{ run_id }}",
            "DATA_INTERVAL_START": "{{ data_interval_start.isoformat() }}",
            "DATA_INTERVAL_END": "{{ data_interval_end.isoformat() }}",
        },
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"{PYTHON_BIN} -m ingestion.load_raw_batches "
            "--batch-id 'BATCH_{{ ds_nodash }}' "
            "--base-date '{{ ds }}' "
            "--num-days 1"
        ),
    )

    with TaskGroup(
        group_id="dbt_staging_layer",
        tooltip="Clean, deduplicate, and validate raw sources",
    ) as staging_group:
        dbt_run_staging = BashOperator(
            task_id="dbt_run_staging",
            env=TASK_ENV,
            bash_command=(
                f"{DBT_BIN} run --project-dir {DBT_PROJECT_DIR} "
                f"--profiles-dir {DBT_PROFILES_DIR} "
                "--select staging"
            ),
        )

        dbt_test_staging = BashOperator(
            task_id="dbt_test_staging",
            env=TASK_ENV,
            bash_command=(
                f"{DBT_BIN} test --project-dir {DBT_PROJECT_DIR} "
                f"--profiles-dir {DBT_PROFILES_DIR} "
                "--select source:raw_remittance staging"
            ),
        )

        dbt_run_staging >> dbt_test_staging

    with TaskGroup(
        group_id="dbt_marts_layer",
        tooltip="Build Kimball facts and reconciliation audit marts",
    ) as marts_group:
        dbt_run_marts = BashOperator(
            task_id="dbt_run_marts",
            env=TASK_ENV,
            bash_command=(
                f"{DBT_BIN} run --project-dir {DBT_PROJECT_DIR} "
                f"--profiles-dir {DBT_PROFILES_DIR} "
                "--select marts"
            ),
        )

    with TaskGroup(
        group_id="tiered_quality_gates",
        tooltip="Blocking Tier-1 accounting invariants and penny-level settlement parity",
    ) as quality_gates_group:
        tier1_accounting_invariants = BashOperator(
            task_id="tier1_accounting_invariants",
            env=TASK_ENV,
            bash_command=(
                f"{DBT_BIN} test --project-dir {DBT_PROJECT_DIR} "
                f"--profiles-dir {DBT_PROFILES_DIR} "
                "--select marts --exclude assert_settled_parity"
            ),
        )

        tier1_settled_parity_gate = BashOperator(
            task_id="tier1_settled_parity_gate",
            env=TASK_ENV,
            bash_command=(
                f"{DBT_BIN} test --project-dir {DBT_PROJECT_DIR} "
                f"--profiles-dir {DBT_PROFILES_DIR} "
                "--select assert_settled_parity"
            ),
        )

    emit_break_triage_digest = BashOperator(
        task_id="emit_break_triage_digest",
        trigger_rule=TriggerRule.ONE_FAILED,
        env=TASK_ENV,
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"{PYTHON_BIN} -c \""
            "import logging; "
            "from ingestion.load_raw_batches import get_db_engine; "
            "from sqlalchemy import text; "
            "logging.basicConfig(level=logging.WARNING); "
            "eng = get_db_engine(); "
            "with eng.connect() as conn: "
            "    rows = conn.execute(text("
            "        'SELECT severity_tier, reconciliation_status, COUNT(*), SUM(principal_variance_usd) "
            "         FROM marts.audit_recon_breaks GROUP BY 1, 2 ORDER BY 1, 2'"
            "    )).fetchall(); "
            "logging.warning('RECON BREAK TRIAGE DIGEST ({{ ds }}): %s', rows)"
            "\""
        ),
    )

    (
        ensure_warehouse_schemas
        >> ingest_raw_remittance_batch
        >> staging_group
        >> marts_group
        >> quality_gates_group
        >> emit_break_triage_digest
    )
