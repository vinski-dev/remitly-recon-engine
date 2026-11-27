-- 1. Ingestion batch audit control table (enforces batch-level idempotency)
create table if not exists raw.ingestion_batches (
   batch_id            varchar(64) primary key,
   source_system       varchar(50) not null,
   batch_date          date not null,
   records_received    integer not null,
   records_loaded      integer not null,
   records_quarantined integer not null,
   status              varchar(20) not null, -- 'COMPLETED', 'FAILED'
   started_at_utc      timestamp not null,
   completed_at_utc    timestamp not null
);

-- 2. Raw Payment Webhook Events (append-only, allows duplicates & out-of-order arrivals)
create table if not exists raw.payment_events (
   event_id               varchar(64) not null,
   transfer_id            varchar(64) not null,
   sender_id_hash         varchar(64) not null,        -- Deterministic SHA-256 PII mask
   recipient_account_hash varchar(64) not null,-- Deterministic SHA-256 PII mask
   corridor               varchar(16) not null,              -- e.g., 'USD-PHP', 'GBP-INR', 'USD-MXN'
   payout_partner_id      varchar(32) not null,
   status                 varchar(24) not null,                -- 'initiated', 'completed', 'reversed', 'failed'
   send_currency          char(3) not null,
   receive_currency       char(3) not null,
   send_amount            numeric(14,2) not null,
   fee_amount             numeric(10,2) not null,
   fx_rate_applied        numeric(14,6) not null,
   event_ts               timestamp not null,                -- Business event timestamp
   _batch_id              varchar(64) not null,
   _loaded_at             timestamp not null default ( now() at time zone 'UTC' ),
   _record_hash           varchar(64) not null
);

create index if not exists idx_raw_payment_events_transfer_id on
   raw.payment_events (
      transfer_id
   );
create index if not exists idx_raw_payment_events_loaded_at on
   raw.payment_events (
      _loaded_at
   );

-- 3. Raw Accounting Ledger Postings (double-entry debit/credit lines)
create table if not exists raw.ledger_postings (
   ledger_entry_id   varchar(64) not null,
   transfer_id       varchar(64) not null,
   corridor          varchar(16) not null,
   payout_partner_id varchar(32) not null,
   entry_type        varchar(32) not null,            -- 'principal_capture', 'fee_revenue', 'partner_payout', 'reversal'
   account_code      varchar(32) not null,          -- '1010_CASH_CLEARING', '2010_PARTNER_PAYABLE', '4010_FEE_REV'
   dc_flag           char(1) not null,                   -- 'D' (Debit) or 'C' (Credit)
   currency          char(3) not null,
   amount_usd        numeric(14,2) not null,
   posted_at_utc     timestamp not null,
   _batch_id         varchar(64) not null,
   _loaded_at        timestamp not null default ( now() at time zone 'UTC' ),
   _record_hash      varchar(64) not null
);

create index if not exists idx_raw_ledger_transfer_id on
   raw.ledger_postings (
      transfer_id
   );
create index if not exists idx_raw_ledger_posted_at on
   raw.ledger_postings (
      posted_at_utc
   );

-- 4. Dead Letter Queue (DLQ) for malformed records isolated during ingestion
create table if not exists raw.quarantine_records (
   quarantine_id      serial primary key,
   source_table       varchar(64) not null,
   reason_code        varchar(64) not null,
   raw_payload        jsonb not null,
   _batch_id          varchar(64) not null,
   quarantined_at_utc timestamp not null default ( now() at time zone 'UTC' )
);