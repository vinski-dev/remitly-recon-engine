# Interview Storytelling Guide: `remitly-recon-engine`

A conversational narrative framework for presenting the **Remitly Reconciliation Insights & Analytics Engine** in technical and behavioral interviews—structured as a 60–90 second pitch, four deep-dive architecture pillars, key metrics, and common follow-up Q&A hooks.

---

## 1. The Hook (The Business Problem — ~20 seconds)

> *"In cross-border payments—like sending money from the US to the Philippines or the UK to India—you’re constantly reconciling two sources of truth that move at different speeds: **real-time payment processor webhooks** and the **double-entry accounting ledger**. In the real world, webhooks retry and arrive out of order, transfers initiated at 11:55 PM UTC settle after midnight, and occasionally a payout partner under-posts principal due to an FX or fee discrepancy. If your data pipeline just does a naive daily sum, your finance team wakes up to false alarms every morning—or worse, misses a real dollar leak."*

---

## 2. What I Built (The Architecture Story — ~60 seconds)

> *"So I built an end-to-end **Remittance Reconciliation & Break Triage Engine** using Python, PostgreSQL, dbt Core, Apache Airflow, and Streamlit. Instead of testing against clean toy data, I wrote a **chaos generator** that intentionally injects six production failure modes—duplicate webhook retries, out-of-order reversals, UTC midnight settlement lags, partner under-postings, holiday volume surges, and corrupt payloads—and designed the platform to handle all of them deterministically."*

### Four Key Design Decisions to Highlight

1. **Idempotent Ingestion & Dead-Letter Quarantine (Python + PostgreSQL)**
   > *"At the landing zone, the batch loader hashes every payload (`_record_hash`) and tracks batch state in a control table (`raw.ingestion_batches`) so Airflow backfills never duplicate rows. If a corrupt webhook arrives—say, a negative amount or missing corridor—it doesn’t crash the whole daily batch; it gets routed to a JSONB Dead Letter Queue (`raw.quarantine_records`) with a reason code so valid events keep flowing."*

2. **Multi-Grain Reconciliation Spine (dbt Core)**
   > *"In dbt, staging views deduplicate webhook retries, and an intermediate state machine resolves the true terminal status of every transfer—so a settled transfer that reverses two hours later nets out to zero properly. Before joining transfers to ledger lines, I pre-aggregate the double-entry ledger per transfer and run a `FULL OUTER JOIN` to prevent fan-out traps and catch orphans on either side."*

3. **Separating Real Money Breaks from Timing Noise (Tier-1 vs. Tier-2)**
   > *"Not every variance should page an engineer at 2 AM. I split breaks into two tiers:*
   > - ***Tier-1 Critical Breaks*** *are real accounting problems—a double-entry ledger that doesn't sum to zero, or a settled transfer where the partner posted $15 less than expected.*
   > - ***Tier-2 Operational Breaks*** *are explainable timing shifts—like a transfer initiated before midnight UTC that settles at 00:05 UTC the next day, or a 3x holiday volume surge on the `USD-PHP` corridor.*
   > *In Airflow, hard accounting invariants and schema contracts block bad data immediately, while settlement parity warnings trigger a downstream read-only triage CLI (`ai_triage_agent/triage_agent.py`) that logs the exact affected `transfer_id` slices and total dollar exposure, and surfaces them in a Streamlit triage dashboard."*

4. **Database & AI Governance (`recon_agent_readonly`)**
   > *"Because both the Streamlit dashboard and our AI diagnostic workflows query the warehouse directly, I enforced least-privilege security at the database level: they connect through a sandboxed `recon_agent_readonly` role with a 15-second statement timeout and SHA-256 masked PII—so an analyst, dashboard, or AI agent can diagnose breaks down to the penny without ever touching raw bank account numbers or mutating production tables."*

---

## 3. The Punchline (The Core Takeaway — ~15 seconds)

> *"The biggest takeaway from building this was that **data quality in fintech isn't just adding `not_null` tests—it's designing for chaos without creating alert fatigue**. By combining idempotent ingestion, enforced dbt model contracts, and a tiered break classification engine, we can account for 100% of variance down to $0.00 unexplained residual while keeping finance focused only on real partner discrepancies."*

---

## 4. Quick Numbers to Keep in Your Back Pocket

- **Corridors & Payout Partners:** `3` corridors (`USD-PHP`, `GBP-INR`, `USD-MXN`) across `6` payout partners.
- **Injected Production Failure Modes (`6`):**
  1. Duplicate webhook retries (`~2%` re-arriving `+120s` later)
  2. Terminal reversals (`~5%` reversing `+2h` post-settlement with contra D/C lines)
  3. UTC midnight cutoff lag (`~3%` initiated `23:50–23:58 UTC` Day *N*, settled `00:02–00:35 UTC` Day *N+1*)
  4. Partner principal under-postings (`~0.6%` posting `$5.00–$25.00` short in ledger)
  5. Corridor holiday surge (`3.2x` volume multiplier on `USD-PHP` Day 9, flagged at `>2.5x` 7-day trailing average)
  6. Corrupt / negative payloads isolated pre-load in `raw.quarantine_records`
- **Automated Quality & Contract Gates (`47` dbt tests):**
  - `11` source & staging gates (fail-fast before marts build)
  - `35` enforced mart schema contract checks (`contract: enforced: true`) + blocking `assert_ledger_zero_sum` invariant (`SUM(signed_amount_usd) = $0.00` per transfer across `1010_CASH_CLEARING`, `2010_PARTNER_PAYABLE`, `4010_FEE_REVENUE`)
  - `1` settlement parity gate (`assert_settled_parity` at `$0.01` precision) feeding the downstream break triage digest CLI.

---

## 5. Common Interviewer Follow-Up Questions & Answers

### Q: *"How do you handle late-arriving events or webhook retries?"*
- **Answer:** At ingestion, every row gets a deterministic `_record_hash` and `_loaded_at` timestamp inside an append-only raw table. In `stg_payment_events`, we deduplicate on `event_id` ordered by `_loaded_at ASC`. Then, in `int_transfer_current_state`, we resolve the transfer's lifecycle using a deterministic state priority (`reversed > failed > completed > initiated`) rather than simply taking the latest timestamp—because in distributed payment systems, a delayed `completed` webhook retry can arrive *after* a `reversed` event.

### Q: *"Why pre-aggregate before joining payment events and ledger postings?"*
- **Answer:** A single transfer generates multiple double-entry ledger lines (debit cash clearing, credit partner payable, credit fee revenue—plus contra entries if reversed). Joining transfer events directly to ledger lines causes a classic relational fan-out that inflates transfer principal. By collapsing `int_transfer_current_state` to 1 row per `transfer_id` and pre-aggregating `stg_ledger_postings` (`1010_CASH_CLEARING`) to 1 row per `transfer_id` before running a `FULL OUTER JOIN`, both sides share the exact same grain.

### Q: *"How did you prevent Airflow backfills from duplicating data?"*
- **Answer:** First, the Airflow DAG is completely thin and deterministic—it passes logical execution date macros (`{{ ds }}`, `{{ ds_nodash }}`) to the loader rather than `datetime.now()`. Second, `load_raw_batches.py` checks `raw.ingestion_batches` before loading: if `BATCH_{{ ds_nodash }}` already has `status = 'COMPLETED'`, it exits cleanly as a no-op; if a previous run failed mid-flight, it cleans up partial rows for that `batch_id` inside a transaction before reloading.
