"""Read-only exporter generating Power BI / Tableau CSV extracts from marts."""

from __future__ import annotations

import argparse
import csv
import logging
from pathlib import Path
from typing import Any

from sqlalchemy import Engine, text

from ai_triage_agent.triage_agent import get_readonly_db_engine

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger(__name__)

ALLOWED_MARTS_TABLES: tuple[str, ...] = (
    "fct_transfers",
    "fct_ledger_entries",
    "audit_recon_breaks",
    "mart_corridor_daily_health",
)


def export_marts_to_csv(
    output_dir: Path | str = Path("data/bi_extracts"),
    engine: Engine | None = None,
) -> dict[str, int]:
    """Export contracted marts tables to CSV using read-only agent credentials."""
    target_dir = Path(output_dir)
    target_dir.mkdir(parents=True, exist_ok=True)
    db_engine = engine or get_readonly_db_engine()

    row_counts: dict[str, int] = {}
    with db_engine.connect() as conn:
        for table_name in ALLOWED_MARTS_TABLES:
            query = text(f"SELECT * FROM marts.{table_name}")
            result = conn.execute(query)
            columns = list(result.keys())
            rows: list[Any] = result.fetchall()

            csv_path = target_dir / f"{table_name}.csv"
            with csv_path.open("w", newline="", encoding="utf-8") as csv_file:
                writer = csv.writer(csv_file)
                writer.writerow(columns)
                writer.writerows(rows)

            row_counts[table_name] = len(rows)
            logger.info("Exported marts.%s -> %s (%d rows)", table_name, csv_path, len(rows))

    return row_counts


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Export contracted marts tables to CSV for Power BI / Tableau import."
    )
    parser.add_argument(
        "--output-dir",
        default="data/bi_extracts",
        help="Destination directory for exported CSV files (default: data/bi_extracts).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    export_marts_to_csv(output_dir=args.output_dir)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
