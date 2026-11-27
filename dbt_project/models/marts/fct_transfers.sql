{{
    config(
        materialized='table',
        on_schema_change='fail'
    )
}}

WITH base_transfers AS (
    SELECT * FROM {{ ref('int_transfer_current_state') }}
)

SELECT
    transfer_id,
    sender_id_hash,
    recipient_account_hash,
    corridor,
    payout_partner_id,
    current_status,
    send_currency,
    receive_currency,
    send_amount_usd,
    fee_amount_usd,
    fx_rate_applied,
    initiated_at_utc,
    settled_at_utc,
    reversed_at_utc,
    failed_at_utc,
    DATE(COALESCE(settled_at_utc, initiated_at_utc)) AS reporting_date_utc,
    ROUND(
        EXTRACT(EPOCH FROM (settled_at_utc - initiated_at_utc)) / 60.0,
        2
    ) AS settlement_duration_minutes,
    CASE
        WHEN
            current_status = 'completed'
            AND ROW_NUMBER() OVER (
                PARTITION BY sender_id_hash, CASE WHEN current_status = 'completed' THEN 1 ELSE 0 END
                ORDER BY settled_at_utc ASC, transfer_id ASC
            ) = 1
            THEN TRUE
        ELSE FALSE
    END AS is_first_settled_transfer,
    latest_loaded_at_utc,
    _batch_id
FROM base_transfers
