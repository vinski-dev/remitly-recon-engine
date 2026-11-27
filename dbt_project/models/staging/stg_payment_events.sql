WITH source_events AS (
    SELECT
        event_id,
        transfer_id,
        sender_id_hash,
        recipient_account_hash,
        corridor,
        payout_partner_id,
        LOWER(TRIM(status)) AS status,
        send_currency,
        receive_currency,
        CAST(send_amount AS NUMERIC(14, 2)) AS send_amount_usd,
        CAST(fee_amount AS NUMERIC(10, 2)) AS fee_amount_usd,
        CAST(fx_rate_applied AS NUMERIC(14, 6)) AS fx_rate_applied,
        event_ts,
        _batch_id,
        _loaded_at,
        _record_hash,
        ROW_NUMBER() OVER (
            PARTITION BY event_id
            ORDER BY _loaded_at ASC
        ) AS _event_retry_rn
    FROM {{ source('raw_remittance', 'payment_events') }}
)

SELECT
    event_id,
    transfer_id,
    sender_id_hash,
    recipient_account_hash,
    corridor,
    payout_partner_id,
    status,
    send_currency,
    receive_currency,
    send_amount_usd,
    fee_amount_usd,
    fx_rate_applied,
    event_ts,
    _batch_id,
    _loaded_at,
    _record_hash
FROM source_events
WHERE _event_retry_rn = 1
