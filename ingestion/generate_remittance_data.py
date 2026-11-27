import hashlib
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Tuple
import pandas as pd

SEED = 42
random.seed(SEED)

CORRIDORS = [
    {"corridor": "USD-PHP", "send_ccy": "USD", "recv_ccy": "PHP", "fx": 58.450000, "partners": ["BDO_PH", "GCASH_PH"]},
    {"corridor": "GBP-INR", "send_ccy": "GBP", "recv_ccy": "INR", "fx": 106.800000, "partners": ["HDFC_IN", "UPI_IN"]},
    {"corridor": "USD-MXN", "send_ccy": "USD", "recv_ccy": "MXN", "fx": 20.150000, "partners": ["SPEI_MX", "OXXO_MX"]},
]


def sha256_mask(value: str, salt: str = "remitly_recon_salt_2026") -> str:
    """Deterministic SHA-256 PII masking preserving referential joinability."""
    return hashlib.sha256(f"{salt}:{value}".encode("utf-8")).hexdigest()


def generate_chaos_dataset(
    base_date: str = "2026-11-16",
    num_days: int = 10,
    daily_base_transfers: int = 120,
) -> Tuple[pd.DataFrame, pd.DataFrame, List[Dict[str, Any]]]:
    """
    Generates realistic cross-border remittance events & double-entry ledger postings
    with 5 injected production failure modes for reconciliation testing:
      1. Duplicate webhook retries (same event_id, later _loaded_at)
      2. Out-of-order terminal events ('completed' arrives AFTER 'reversed' in _loaded_at)
      3. Date-cutoff lag (created 23:55 UTC Day N, settled 00:20 UTC Day N+1)
      4. Partner under-posting / FX rounding break (> $0.01 variance)
      5. USD-PHP holiday volume surge (3.2x spike on Day 9)
      6. Malformed records routed to Dead Letter Queue (negative amounts / null corridor)
    """
    start_dt = datetime.strptime(base_date, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    payment_events: List[Dict[str, Any]] = []
    ledger_postings: List[Dict[str, Any]] = []
    malformed_rows: List[Dict[str, Any]] = []

    sender_pool = [f"SENDER_{i:04d}" for i in range(1, 251)]
    txn_counter = 100000

    for day_offset in range(num_days):
        current_day = start_dt + timedelta(days=day_offset)

        for cfg in CORRIDORS:
            # Inject 3.2x holiday volume spike on USD-PHP on Day 8 (index 8 of 0..9)
            volume_multiplier = 3.2 if (day_offset == 8 and cfg["corridor"] == "USD-PHP") else 1.0
            n_transfers = int(daily_base_transfers * volume_multiplier)

            for _ in range(n_transfers):
                txn_counter += 1
                transfer_id = f"TXN_{txn_counter}"
                sender_raw = random.choice(sender_pool)
                recipient_raw = f"ACCT_{random.randint(100000, 999999)}"
                partner = random.choice(cfg["partners"])

                send_amount = round(random.uniform(50.0, 1200.0), 2)
                fee_amount = round(2.99 if send_amount < 500 else 4.99, 2)
                fx_rate = round(cfg["fx"] * random.uniform(0.998, 1.002), 6)

                # Standard initiated timestamp
                init_ts = current_day + timedelta(
                    hours=random.randint(0, 22),
                    minutes=random.randint(0, 59),
                    seconds=random.randint(0, 59),
                )

                # Chaos Mode 3: 3% Date-cutoff boundary transfers (23:52 UTC -> settles next day)
                if random.random() < 0.03:
                    init_ts = current_day + timedelta(hours=23, minutes=random.randint(50, 58))

                # 1. Always emit 'initiated' event
                payment_events.append(
                    {
                        "event_id": f"EVT_{txn_counter}_INIT",
                        "transfer_id": transfer_id,
                        "sender_id_hash": sha256_mask(sender_raw),
                        "recipient_account_hash": sha256_mask(recipient_raw),
                        "corridor": cfg["corridor"],
                        "payout_partner_id": partner,
                        "status": "initiated",
                        "send_currency": cfg["send_ccy"],
                        "receive_currency": cfg["recv_ccy"],
                        "send_amount": send_amount,
                        "fee_amount": fee_amount,
                        "fx_rate_applied": fx_rate,
                        "event_ts": init_ts.strftime("%Y-%m-%d %H:%M:%S"),
                        "simulated_load_delay_sec": 5,
                    }
                )

                # Determine lifecycle outcome: 92% completed, 5% reversed, 3% failed
                roll = random.random()
                if roll < 0.03:
                    fail_ts = init_ts + timedelta(minutes=3)
                    payment_events.append(
                        {
                            "event_id": f"EVT_{txn_counter}_FAIL",
                            "transfer_id": transfer_id,
                            "sender_id_hash": sha256_mask(sender_raw),
                            "recipient_account_hash": sha256_mask(recipient_raw),
                            "corridor": cfg["corridor"],
                            "payout_partner_id": partner,
                            "status": "failed",
                            "send_currency": cfg["send_ccy"],
                            "receive_currency": cfg["recv_ccy"],
                            "send_amount": send_amount,
                            "fee_amount": fee_amount,
                            "fx_rate_applied": fx_rate,
                            "event_ts": fail_ts.strftime("%Y-%m-%d %H:%M:%S"),
                            "simulated_load_delay_sec": 10,
                        }
                    )
                    continue

                # Completed event
                settle_ts = init_ts + timedelta(minutes=random.randint(12, 35))
                completed_evt = {
                    "event_id": f"EVT_{txn_counter}_COMP",
                    "transfer_id": transfer_id,
                    "sender_id_hash": sha256_mask(sender_raw),
                    "recipient_account_hash": sha256_mask(recipient_raw),
                    "corridor": cfg["corridor"],
                    "payout_partner_id": partner,
                    "status": "completed",
                    "send_currency": cfg["send_ccy"],
                    "receive_currency": cfg["recv_ccy"],
                    "send_amount": send_amount,
                    "fee_amount": fee_amount,
                    "fx_rate_applied": fx_rate,
                    "event_ts": settle_ts.strftime("%Y-%m-%d %H:%M:%S"),
                    "simulated_load_delay_sec": 15,
                }

                # Chaos Mode 2: 1% Out-of-order terminal arrival ('completed' arrives AFTER 'reversed')
                is_reversed = roll < 0.08
                if is_reversed:
                    rev_ts = settle_ts + timedelta(hours=2)
                    completed_evt["simulated_load_delay_sec"] = 9000  # Arrives late in _loaded_at!
                    payment_events.append(completed_evt)
                    payment_events.append(
                        {
                            "event_id": f"EVT_{txn_counter}_REV",
                            "transfer_id": transfer_id,
                            "sender_id_hash": sha256_mask(sender_raw),
                            "recipient_account_hash": sha256_mask(recipient_raw),
                            "corridor": cfg["corridor"],
                            "payout_partner_id": partner,
                            "status": "reversed",
                            "send_currency": cfg["send_ccy"],
                            "receive_currency": cfg["recv_ccy"],
                            "send_amount": send_amount,
                            "fee_amount": fee_amount,
                            "fx_rate_applied": fx_rate,
                            "event_ts": rev_ts.strftime("%Y-%m-%d %H:%M:%S"),
                            "simulated_load_delay_sec": 7220,
                        }
                    )
                else:
                    payment_events.append(completed_evt)

                # Chaos Mode 1: 2% Duplicate webhook retry (identical event_id, later load time)
                if random.random() < 0.02:
                    dup_evt = dict(completed_evt)
                    dup_evt["simulated_load_delay_sec"] += 120
                    payment_events.append(dup_evt)

                # --- Double-Entry Ledger Postings ---
                # Chaos Mode 4: 0.6% Partner under-posting break on completed transfers
                ledger_principal = send_amount
                if (not is_reversed) and (random.random() < 0.006):
                    ledger_principal = round(send_amount - random.uniform(5.0, 25.0), 2)

                # Balanced double-entry pair for principal capture (Debit Cash, Credit Partner Payable)
                ledger_postings.extend(
                    [
                        {
                            "ledger_entry_id": f"LED_{txn_counter}_CAP_D",
                            "transfer_id": transfer_id,
                            "corridor": cfg["corridor"],
                            "payout_partner_id": partner,
                            "entry_type": "principal_capture",
                            "account_code": "1010_CASH_CLEARING",
                            "dc_flag": "D",
                            "currency": "USD",
                            "amount_usd": ledger_principal,
                            "posted_at_utc": settle_ts.strftime("%Y-%m-%d %H:%M:%S"),
                        },
                        {
                            "ledger_entry_id": f"LED_{txn_counter}_CAP_C",
                            "transfer_id": transfer_id,
                            "corridor": cfg["corridor"],
                            "payout_partner_id": partner,
                            "entry_type": "principal_capture",
                            "account_code": "2010_PARTNER_PAYABLE",
                            "dc_flag": "C",
                            "currency": "USD",
                            "amount_usd": ledger_principal,
                            "posted_at_utc": settle_ts.strftime("%Y-%m-%d %H:%M:%S"),
                        },
                        # Balanced fee revenue pair
                        {
                            "ledger_entry_id": f"LED_{txn_counter}_FEE_D",
                            "transfer_id": transfer_id,
                            "corridor": cfg["corridor"],
                            "payout_partner_id": partner,
                            "entry_type": "fee_revenue",
                            "account_code": "1010_CASH_CLEARING",
                            "dc_flag": "D",
                            "currency": "USD",
                            "amount_usd": fee_amount,
                            "posted_at_utc": settle_ts.strftime("%Y-%m-%d %H:%M:%S"),
                        },
                        {
                            "ledger_entry_id": f"LED_{txn_counter}_FEE_C",
                            "transfer_id": transfer_id,
                            "corridor": cfg["corridor"],
                            "payout_partner_id": partner,
                            "entry_type": "fee_revenue",
                            "account_code": "4010_FEE_REVENUE",
                            "dc_flag": "C",
                            "currency": "USD",
                            "amount_usd": fee_amount,
                            "posted_at_utc": settle_ts.strftime("%Y-%m-%d %H:%M:%S"),
                        },
                    ]
                )

                # Append contra reversal entries when reversed
                if is_reversed:
                    rev_ts = settle_ts + timedelta(hours=2)
                    ledger_postings.extend(
                        [
                            {
                                "ledger_entry_id": f"LED_{txn_counter}_REV_D",
                                "transfer_id": transfer_id,
                                "corridor": cfg["corridor"],
                                "payout_partner_id": partner,
                                "entry_type": "reversal",
                                "account_code": "2010_PARTNER_PAYABLE",
                                "dc_flag": "D",
                                "currency": "USD",
                                "amount_usd": ledger_principal,
                                "posted_at_utc": rev_ts.strftime("%Y-%m-%d %H:%M:%S"),
                            },
                            {
                                "ledger_entry_id": f"LED_{txn_counter}_REV_C",
                                "transfer_id": transfer_id,
                                "corridor": cfg["corridor"],
                                "payout_partner_id": partner,
                                "entry_type": "reversal",
                                "account_code": "1010_CASH_CLEARING",
                                "dc_flag": "C",
                                "currency": "USD",
                                "amount_usd": ledger_principal,
                                "posted_at_utc": rev_ts.strftime("%Y-%m-%d %H:%M:%S"),
                            },
                        ]
                    )

    # Chaos Mode 6: Inject 3 malformed records for Dead Letter Queue testing
    malformed_rows = [
        {"event_id": "EVT_BAD_001", "transfer_id": "TXN_BAD_001", "corridor": None, "send_amount": 100.0},
        {"event_id": "EVT_BAD_002", "transfer_id": "TXN_BAD_002", "corridor": "USD-PHP", "send_amount": -50.0},
        {"event_id": "EVT_BAD_003", "transfer_id": None, "corridor": "GBP-INR", "send_amount": 250.0},
    ]

    return pd.DataFrame(payment_events), pd.DataFrame(ledger_postings), malformed_rows


if __name__ == "__main__":
    out_dir = Path("data")
    out_dir.mkdir(exist_ok=True)
    events_df, ledger_df, bad_rows = generate_chaos_dataset()
    events_df.to_csv(out_dir / "payment_events.csv", index=False)
    ledger_df.to_csv(out_dir / "ledger_postings.csv", index=False)
    with open(out_dir / "malformed_events.json", "w", encoding="utf-8") as f:
        json.dump(bad_rows, f, indent=2)
    print(f"Generated {len(events_df)} payment events, {len(ledger_df)} ledger entries, {len(bad_rows)} DLQ rows.")
