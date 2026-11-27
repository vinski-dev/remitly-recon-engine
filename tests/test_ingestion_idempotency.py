from unittest.mock import MagicMock

from ingestion.generate_remittance_data import generate_chaos_dataset, sha256_mask
from ingestion.load_raw_batches import compute_record_hash, is_batch_already_loaded, parse_args


def test_sha256_mask_is_deterministic() -> None:
    first = sha256_mask("SENDER_0001")
    second = sha256_mask("SENDER_0001")
    different = sha256_mask("SENDER_0002")
    assert first == second
    assert len(first) == 64
    assert first != different


def test_compute_record_hash_key_order_invariant() -> None:
    payload_a = {"transfer_id": "TXN_1", "send_amount": 100.50, "corridor": "USD-PHP"}
    payload_b = {"corridor": "USD-PHP", "transfer_id": "TXN_1", "send_amount": 100.50}
    assert compute_record_hash(payload_a) == compute_record_hash(payload_b)


def test_generate_chaos_dataset_produces_balanced_ledger_and_dlq() -> None:
    events_df, ledger_df, malformed_rows = generate_chaos_dataset(
        base_date="2026-11-20",
        num_days=1,
        daily_base_transfers=20,
    )
    assert not events_df.empty
    assert not ledger_df.empty
    assert len(malformed_rows) == 3

    # Verify double-entry debit/credit balance per transfer_id == $0.00
    signed = ledger_df.assign(
        signed_usd=ledger_df.apply(
            lambda r: r["amount_usd"] if r["dc_flag"] == "D" else -r["amount_usd"],
            axis=1,
        )
    )
    imbalances = signed.groupby("transfer_id")["signed_usd"].sum().round(2)
    assert (imbalances == 0.0).all()


def test_is_batch_already_loaded_guard() -> None:
    mock_engine = MagicMock()
    mock_conn = mock_engine.connect.return_value.__enter__.return_value

    mock_conn.execute.return_value.first.return_value = (1,)
    assert is_batch_already_loaded(mock_engine, "BATCH_20261128") is True

    mock_conn.execute.return_value.first.return_value = None
    assert is_batch_already_loaded(mock_engine, "BATCH_20261129") is False


def test_parse_args_accepts_airflow_macros() -> None:
    args = parse_args(["--batch-id", "BATCH_20261128", "--base-date", "2026-11-28", "--num-days", "1"])
    assert args.batch_id == "BATCH_20261128"
    assert args.base_date == "2026-11-28"
    assert args.num_days == 1
