{{
    config(
        materialized='table',
        on_schema_change='fail'
    )
}}

SELECT
    ledger_entry_id,
    transfer_id,
    corridor,
    payout_partner_id,
    entry_type,
    account_code,
    dc_flag,
    currency,
    amount_usd,
    signed_amount_usd,
    posted_at_utc,
    DATE(posted_at_utc) AS posting_date_utc,
    _loaded_at,
    _batch_id
FROM {{ ref('stg_ledger_postings') }}
