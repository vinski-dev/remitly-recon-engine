from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import MagicMock

import yaml

from bi_serving.export_bi_extracts import ALLOWED_MARTS_TABLES, export_marts_to_csv

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def test_powerbi_pbids_is_valid_postgresql_connection_spec() -> None:
    pbids_path = PROJECT_ROOT / "bi_serving" / "powerbi" / "remitly_recon_marts.pbids"
    assert pbids_path.exists(), "Power BI .pbids launcher file must exist"

    payload = json.loads(pbids_path.read_text(encoding="utf-8"))
    assert payload["version"] == "0.1"
    assert len(payload["connections"]) == 1

    conn_details = payload["connections"][0]["details"]
    assert conn_details["protocol"] == "postgresql"
    assert conn_details["address"]["database"] == "remitly_recon"


def test_dbt_exposures_reference_all_four_contracted_marts() -> None:
    exposures_path = PROJECT_ROOT / "dbt_project" / "models" / "marts" / "_marts__exposures.yml"
    assert exposures_path.exists(), "dbt _marts__exposures.yml must exist"

    parsed = yaml.safe_load(exposures_path.read_text(encoding="utf-8"))
    exposures = {item["name"]: item for item in parsed["exposures"]}

    assert "powerbi_executive_recon_report" in exposures
    pbi_deps = exposures["powerbi_executive_recon_report"]["depends_on"]
    for mart in ALLOWED_MARTS_TABLES:
        assert f"ref('{mart}')" in pbi_deps


def test_export_marts_to_csv_writes_all_contracted_marts(tmp_path: Path) -> None:
    conn = MagicMock()

    def _fake_execute(_query: object) -> MagicMock:
        res = MagicMock()
        res.keys.return_value = ["transfer_id", "corridor", "amount_usd"]
        res.fetchall.return_value = [
            ("TXN_20261116_0001", "USD-PHP", "150.00"),
            ("TXN_20261116_0002", "GBP-INR", "320.00"),
        ]
        return res

    conn.execute.side_effect = _fake_execute
    engine = MagicMock()
    engine.connect.return_value.__enter__.return_value = conn

    counts = export_marts_to_csv(output_dir=tmp_path, engine=engine)

    assert set(counts.keys()) == set(ALLOWED_MARTS_TABLES)
    for mart in ALLOWED_MARTS_TABLES:
        csv_file = tmp_path / f"{mart}.csv"
        assert csv_file.exists()
        assert counts[mart] == 2
