with source_postings as (
    select
        ledger_entry_id,
        transfer_id,
        corridor,
        payout_partner_id,
        lower(trim(entry_type)) as entry_type,
        account_code,
        upper(trim(dc_flag)) as dc_flag,
        currency,
        cast(amount_usd as numeric(
            14,
            2
        )) as amount_usd,
        case
            when upper(trim(dc_flag)) = 'D'
                then
                    cast(amount_usd as numeric(
                        14,
                        2
                    ))
            when upper(trim(dc_flag)) = 'C'
                then
                    -1 * cast(amount_usd as numeric(
                        14,
                        2
                    ))
            else
                0.00
        end as signed_amount_usd,
        posted_at_utc,
        _batch_id,
        _loaded_at,
        _record_hash,
        row_number()
            over (
                partition by ledger_entry_id
                order by _loaded_at asc
            ) as _posting_rn
    from {{ source('raw_remittance', 'ledger_postings') }}
)

select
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
    _batch_id,
    _loaded_at,
    _record_hash
from source_postings
where _posting_rn = 1
