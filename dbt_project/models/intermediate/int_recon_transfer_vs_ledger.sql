with transfer_spine as (
    select
        transfer_id,
        corridor,
        payout_partner_id,
        current_status,
        send_amount_usd,
        fee_amount_usd,
        initiated_at_utc,
        settled_at_utc,
        reversed_at_utc,
        case
            when current_status = 'completed'
                then
                    send_amount_usd
            else
                0.00
        end as expected_net_principal_usd
    from
      {{
            ref('int_transfer_current_state')
         }}
),

-- Pre-aggregate cash clearing principal lines to transfer_id grain (prevents fan-out)
ledger_cash_principal as (
    select
        transfer_id,
        max(corridor) as corridor,
        max(payout_partner_id) as payout_partner_id,
        min(posted_at_utc) as first_posted_at_utc,
        max(posted_at_utc) as last_posted_at_utc,
        sum(
            case
                when
                    account_code = '1010_CASH_CLEARING'
                    and entry_type in (
                        'principal_capture',
                        'reversal'
                    )
                    then
                        signed_amount_usd
                else
                    0.00
            end
        ) as actual_net_principal_usd,
        sum(
            case
                when
                    account_code = '1010_CASH_CLEARING'
                    and entry_type = 'fee_revenue'
                    then
                        signed_amount_usd
                else
                    0.00
            end
        ) as actual_fee_usd
    from
      {{
            ref('stg_ledger_postings')
         }}
    group by 1
)

select
    coalesce(
        t.transfer_id,
        l.transfer_id
    ) as transfer_id,
    coalesce(
        t.corridor,
        l.corridor
    ) as corridor,
    coalesce(
        t.payout_partner_id,
        l.payout_partner_id
    ) as payout_partner_id,
    coalesce(
        t.current_status,
        'orphan_ledger'
    ) as current_status,
    t.initiated_at_utc,
    t.settled_at_utc,
    l.first_posted_at_utc,
    coalesce(
        t.expected_net_principal_usd,
        0.00
    ) as expected_net_principal_usd,
    coalesce(
        l.actual_net_principal_usd,
        0.00
    ) as actual_net_principal_usd,
    round(
        coalesce(
            t.expected_net_principal_usd,
            0.00
        ) - coalesce(
            l.actual_net_principal_usd,
            0.00
        ),
        2
    ) as principal_variance_usd,
    case
        when t.transfer_id is null
            then
                '4_ORPHAN_LEDGER_ENTRY'
        when
            l.transfer_id is null
            and t.current_status in (
                'initiated',
                'failed'
            )
            then
                '0_MATCHED_UNSETTLED'
        when
            l.transfer_id is null
            and t.current_status = 'completed'
            then
                '3_MISSING_LEDGER_POSTING'
        when
            abs(coalesce(
                t.expected_net_principal_usd,
                0.00
            ) - coalesce(
                l.actual_net_principal_usd,
                0.00
            )) > 0.01
            then
                '1_PARTNER_UNDERPOSTING_OR_FX_BREAK'
        when
            t.initiated_at_utc is not null
            and t.settled_at_utc is not null
            and date(t.initiated_at_utc) <> date(t.settled_at_utc)
            then
                '2_TIMING_CUTOFF_SHIFT'
        else
            '0_MATCHED'
    end as reconciliation_status
from transfer_spine as t
full outer join ledger_cash_principal as l
    on t.transfer_id = l.transfer_id
