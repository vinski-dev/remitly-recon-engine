import ast
from pathlib import Path

import pytest

DAG_FILE = Path(__file__).resolve().parents[1] / "airflow" / "dags" / "remitly_recon_dag.py"


def test_dag_file_exists_and_parses_valid_ast() -> None:
    assert DAG_FILE.exists(), f"Missing DAG file: {DAG_FILE}"
    source = DAG_FILE.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(DAG_FILE))
    assert tree is not None


def test_dag_enforces_determinism_and_governance_standards() -> None:
    """Verify GEMINI.md Section 7 standards statically (cross-platform, including Windows)."""
    source = DAG_FILE.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(DAG_FILE))

    # 1. Forbid non-deterministic datetime.now() / datetime.utcnow() calls
    forbidden_calls = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            if node.func.attr in {"now", "utcnow", "today"}:
                forbidden_calls.append(node.func.attr)
    assert not forbidden_calls, f"Non-deterministic datetime call(s) found in DAG: {forbidden_calls}"

    # 2. Enforce thin top-level imports (no pandas / psycopg2 / dbt heavy imports at parse time)
    heavy_modules = {"pandas", "psycopg2", "sqlalchemy", "dbt"}
    imported_roots = set()
    for node in tree.body:
        if isinstance(node, ast.Import):
            for alias in node.names:
                imported_roots.add(alias.name.split(".")[0])
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported_roots.add(node.module.split(".")[0])
    overlap = imported_roots & heavy_modules
    assert not overlap, f"DAG must stay thin at parse time; found heavy top-level imports: {overlap}"

    # 3. Verify deterministic Airflow macro usage and required governance parameters
    assert "{{ ds }}" in source
    assert "{{ ds_nodash }}" in source
    assert "ai_triage_agent.triage_agent" in source
    assert "-c " not in source
    assert "catchup=False" in source
    assert '"retries":' in source
    assert '"retry_delay":' in source
    assert '"execution_timeout":' in source
    assert "tags=" in source


def test_airflow_dagbag_loads_cleanly_when_installed() -> None:
    """Full DagBag graph & dependency validation on Linux / Airflow CI runners."""
    airflow_models = pytest.importorskip("airflow.models")
    dagbag = airflow_models.DagBag(
        dag_folder=str(DAG_FILE.parent),
        include_examples=False,
    )
    assert not dagbag.import_errors, f"Airflow DagBag import errors: {dagbag.import_errors}"
    assert "remitly_daily_reconciliation" in dagbag.dags

    dag = dagbag.dags["remitly_daily_reconciliation"]
    assert dag is not None
    assert dag.catchup is False
    assert dag.max_active_runs == 1
    assert set(dag.tags) >= {"remitly", "reconciliation", "dbt"}

    expected_tasks = {
        "ensure_warehouse_schemas",
        "ingest_raw_remittance_batch",
        "profile_raw_batch_and_dlq",
        "dbt_staging_layer.dbt_run_staging",
        "dbt_staging_layer.dbt_test_staging",
        "dbt_marts_layer.dbt_run_marts",
        "tiered_quality_gates.tier1_accounting_invariants",
        "tiered_quality_gates.tier1_settled_parity_gate",
        "audit_quality_readiness",
        "emit_break_triage_digest",
        "refresh_powerbi_serving_extracts",
    }
    assert set(dag.task_ids) == expected_tasks

    # Verify fail-fast ordering: staging tests gate mart refresh
    stg_test = dag.get_task("dbt_staging_layer.dbt_test_staging")
    marts_run = dag.get_task("dbt_marts_layer.dbt_run_marts")
    assert "dbt_marts_layer.dbt_run_marts" in stg_test.downstream_task_ids
    assert "tiered_quality_gates.tier1_accounting_invariants" in marts_run.downstream_task_ids
    assert "tiered_quality_gates.tier1_settled_parity_gate" in marts_run.downstream_task_ids
