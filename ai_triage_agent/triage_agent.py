"""Read-only reconciliation break triage digest CLI for Airflow & operational alerting."""

from __future__ import annotations

import argparse
import logging
import os
from decimal import Decimal
from typing import Any

from dotenv import load_dotenv
from sqlalchemy import Engine, create_engine, text

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger(__name__)

SUMMARY_SQL = text(
    """
    SELECT
        severity_tier,
        reconciliation_status,
        COUNT(*) AS break_count,
        COALESCE(SUM(principal_variance_usd), 0) AS total_variance_usd
    FROM marts.audit_recon_breaks
    GROUP BY severity_tier, reconciliation_status
    ORDER BY severity_tier, reconciliation_status
    """
)

TOP_CRITICAL_SQL = text(
    """
    SELECT
        transfer_id,
        corridor,
        payout_partner_id,
        principal_variance_usd,
        reconciliation_status
    FROM marts.audit_recon_breaks
    WHERE severity_tier = 'TIER_1_CRITICAL_BREAK'
    ORDER BY ABS(principal_variance_usd) DESC, transfer_id ASC
    LIMIT :limit
    """
)


def get_readonly_db_engine() -> Engine:
    """Create a PostgreSQL SQLAlchemy engine preferring read-only agent credentials."""
    host = os.getenv("POSTGRES_HOST", "localhost")
    port = os.getenv("POSTGRES_PORT", "5432")
    db = os.getenv("POSTGRES_DB", "remitly_recon")
    user = os.getenv("RECON_AGENT_USER") or os.getenv("POSTGRES_USER", "recon_admin")
    pwd = os.getenv("RECON_AGENT_PASSWORD") or os.getenv("POSTGRES_PASSWORD", "change_me_local_dev")
    return create_engine(f"postgresql+psycopg2://{user}:{pwd}@{host}:{port}/{db}")


def _to_float(value: Decimal | float | int | None) -> float:
    if value is None:
        return 0.0
    return float(value)


def emit_triage_digest(run_date: str, engine: Engine | None = None, top_n: int = 10) -> dict[str, Any]:
    """Query marts.audit_recon_breaks and emit a structured operational digest to logs."""
    db_engine = engine or get_readonly_db_engine()

    with db_engine.connect() as conn:
        summary_rows = [
            {
                "severity_tier": str(row[0]),
                "reconciliation_status": str(row[1]),
                "break_count": int(row[2]),
                "total_variance_usd": round(_to_float(row[3]), 2),
            }
            for row in conn.execute(SUMMARY_SQL).fetchall()
        ]
        top_critical_rows = [
            {
                "transfer_id": str(row[0]),
                "corridor": str(row[1]),
                "payout_partner_id": str(row[2]),
                "principal_variance_usd": round(_to_float(row[3]), 2),
                "reconciliation_status": str(row[4]),
            }
            for row in conn.execute(TOP_CRITICAL_SQL, {"limit": top_n}).fetchall()
        ]

    tier1_count = sum(
        item["break_count"] for item in summary_rows if item["severity_tier"] == "TIER_1_CRITICAL_BREAK"
    )
    tier1_variance_usd = round(
        sum(
            item["total_variance_usd"]
            for item in summary_rows
            if item["severity_tier"] == "TIER_1_CRITICAL_BREAK"
        ),
        2,
    )

    digest: dict[str, Any] = {
        "run_date": run_date,
        "tier1_critical_count": tier1_count,
        "tier1_variance_usd": tier1_variance_usd,
        "summary": summary_rows,
        "top_critical_breaks": top_critical_rows,
    }

    if tier1_count > 0:
        logger.warning(
            "RECON BREAK TRIAGE DIGEST (%s): %d Tier-1 critical break(s) totaling $%.2f USD variance | summary=%s | sample_breaks=%s",
            run_date,
            tier1_count,
            tier1_variance_usd,
            summary_rows,
            top_critical_rows,
        )
    else:
        logger.info(
            "RECON BREAK TRIAGE DIGEST (%s): 0 Tier-1 critical breaks detected | summary=%s",
            run_date,
            summary_rows,
        )

    return digest


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Emit Remitly reconciliation break triage digest.")
    parser.add_argument(
        "--run-date",
        required=True,
        help="Deterministic Airflow logical execution date (YYYY-MM-DD).",
    )
    parser.add_argument(
        "--top-n",
        type=int,
        default=10,
        help="Maximum number of sample Tier-1 breaks to include in digest output.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    emit_triage_digest(run_date=args.run_date, top_n=args.top_n)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
