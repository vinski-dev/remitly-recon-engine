import argparse
import hashlib
import json
import logging
import os
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List

import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import Engine, create_engine, text

from ingestion.generate_remittance_data import generate_chaos_dataset

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger(__name__)


def get_db_engine() -> Engine:
    host = os.getenv("POSTGRES_HOST", "localhost")
    port = os.getenv("POSTGRES_PORT", "5432")
    db = os.getenv("POSTGRES_DB", "remitly_recon")
    user = os.getenv("POSTGRES_USER", "recon_admin")
    pwd = os.getenv("POSTGRES_PASSWORD", "change_me_local_dev")
    return create_engine(f"postgresql+psycopg2://{user}:{pwd}@{host}:{port}/{db}")


def compute_record_hash(row: Dict[str, Any]) -> str:
    serialized = json.dumps(row, sort_keys=True, default=str)
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()


def is_batch_already_loaded(engine: Engine, batch_id: str) -> bool:
    query = text("SELECT 1 FROM raw.ingestion_batches WHERE batch_id = :batch_id AND status = 'COMPLETED'")
    with engine.connect() as conn:
        return conn.execute(query, {"batch_id": batch_id}).first() is not None


def load_batch_idempotently(
    batch_id: str = "BATCH_2026_11_25_INIT",
    base_date: str = "2026-11-16",
    num_days: int = 10,
    daily_base_transfers: int = 120,
) -> None:
    engine = get_db_engine()

    # 1. Idempotency Guard: Skip if batch already completed
    if is_batch_already_loaded(engine, batch_id):
        logger.info("[IDEMPOTENT SKIP] Batch '%s' is already COMPLETED in raw.ingestion_batches.", batch_id)
        return

    started_at = datetime.now(timezone.utc).replace(tzinfo=None)
    batch_date = datetime.strptime(base_date, "%Y-%m-%d").date()
    events_df, ledger_df, malformed_rows = generate_chaos_dataset(
        base_date=base_date,
        num_days=num_days,
        daily_base_transfers=daily_base_transfers,
    )

    # 2. Validate & Quarantine malformed records (Dead Letter Queue pattern)
    quarantine_payloads: List[Dict[str, Any]] = []
    for bad in malformed_rows:
        reason = (
            "MISSING_REQUIRED_KEY" if (not bad.get("transfer_id") or not bad.get("corridor")) else "NEGATIVE_AMOUNT"
        )
        quarantine_payloads.append(
            {
                "source_table": "raw.payment_events",
                "reason_code": reason,
                "raw_payload": json.dumps(bad),
                "_batch_id": batch_id,
                "quarantined_at_utc": started_at,
            }
        )

    # Also filter any unexpected bad rows from events_df
    valid_mask = events_df["transfer_id"].notna() & events_df["corridor"].notna() & (events_df["send_amount"] > 0)
    invalid_df = events_df[~valid_mask]
    for _, row in invalid_df.iterrows():
        quarantine_payloads.append(
            {
                "source_table": "raw.payment_events",
                "reason_code": "SCHEMA_CONTRACT_VIOLATION",
                "raw_payload": json.dumps(row.to_dict(), default=str),
                "_batch_id": batch_id,
                "quarantined_at_utc": started_at,
            }
        )

    clean_events = events_df[valid_mask].copy()

    # 3. Compute realistic _loaded_at (event_ts + simulated_load_delay_sec) & _record_hash
    clean_events["_loaded_at"] = pd.to_datetime(clean_events["event_ts"]) + pd.to_timedelta(
        clean_events["simulated_load_delay_sec"], unit="s"
    )
    clean_events["_batch_id"] = batch_id
    clean_events["_record_hash"] = clean_events.drop(columns=["simulated_load_delay_sec"]).apply(
        lambda r: compute_record_hash(r.to_dict()), axis=1
    )
    clean_events = clean_events.drop(columns=["simulated_load_delay_sec"])

    ledger_df["_loaded_at"] = pd.to_datetime(ledger_df["posted_at_utc"]) + timedelta(seconds=20)
    ledger_df["_batch_id"] = batch_id
    ledger_df["_record_hash"] = ledger_df.apply(lambda r: compute_record_hash(r.to_dict()), axis=1)

    # 4. Atomic transaction load + batch audit log
    with engine.begin() as conn:
        clean_events.to_sql(
            "payment_events", conn, schema="raw", if_exists="append", index=False, method="multi", chunksize=1000
        )
        ledger_df.to_sql(
            "ledger_postings", conn, schema="raw", if_exists="append", index=False, method="multi", chunksize=1000
        )

        if quarantine_payloads:
            pd.DataFrame(quarantine_payloads).to_sql(
                "quarantine_records", conn, schema="raw", if_exists="append", index=False
            )

        completed_at = datetime.now(timezone.utc).replace(tzinfo=None)
        conn.execute(
            text("""
                INSERT INTO raw.ingestion_batches (
                    batch_id, source_system, batch_date, records_received,
                    records_loaded, records_quarantined, status, started_at_utc, completed_at_utc
                ) VALUES (
                    :batch_id, :source_system, :batch_date, :records_received,
                    :records_loaded, :records_quarantined, 'COMPLETED', :started_at_utc, :completed_at_utc
                )
            """),
            {
                "batch_id": batch_id,
                "source_system": "REMITLY_CORE_LEDGER_SIM",
                "batch_date": batch_date,
                "records_received": len(events_df) + len(ledger_df) + len(malformed_rows),
                "records_loaded": len(clean_events) + len(ledger_df),
                "records_quarantined": len(quarantine_payloads),
                "started_at_utc": started_at,
                "completed_at_utc": completed_at,
            },
        )

    logger.info(
        "[SUCCESS] Batch '%s' loaded: %d events, %d ledger postings, %d quarantined.",
        batch_id,
        len(clean_events),
        len(ledger_df),
        len(quarantine_payloads),
    )


def parse_args(argv: List[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Idempotent raw remittance & ledger batch loader.")
    parser.add_argument(
        "--batch-id",
        type=str,
        default="BATCH_2026_11_25_INIT",
        help="Deterministic batch identifier (e.g., BATCH_{{ ds_nodash }}).",
    )
    parser.add_argument(
        "--base-date",
        type=str,
        default="2026-11-16",
        help="Logical UTC date (YYYY-MM-DD) for deterministic batch generation.",
    )
    parser.add_argument(
        "--num-days",
        type=int,
        default=10,
        help="Number of days to generate starting from base-date.",
    )
    parser.add_argument(
        "--daily-base-transfers",
        type=int,
        default=120,
        help="Daily baseline transfer count per corridor.",
    )
    return parser.parse_args(argv)


if __name__ == "__main__":
    cli_args = parse_args()
    load_batch_idempotently(
        batch_id=cli_args.batch_id,
        base_date=cli_args.base_date,
        num_days=cli_args.num_days,
        daily_base_transfers=cli_args.daily_base_transfers,
    )
