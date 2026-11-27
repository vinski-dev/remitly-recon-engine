with events as (
    select *
    from
      {{
            ref('stg_payment_events')
         }}
),

milestones as (
    select
        transfer_id,
        min(
            case
                when status = 'initiated' then
                    event_ts
            end
        ) as initiated_at_utc,
        min(
            case
                when status = 'completed' then
                    event_ts
            end
        ) as settled_at_utc,
        min(
            case
                when status = 'reversed' then
                    event_ts
            end
        ) as reversed_at_utc,
        min(
            case
                when status = 'failed' then
                    event_ts
            end
        ) as failed_at_utc,
        max(_loaded_at) as latest_loaded_at_utc,
        count(*) as total_valid_events
    from events
    group by 1
),

ranked_state as (
    select
        transfer_id,
        sender_id_hash,
        recipient_account_hash,
        corridor,
        payout_partner_id,
        status as current_status,
        send_currency,
        receive_currency,
        send_amount_usd,
        fee_amount_usd,
        fx_rate_applied,
        event_ts as latest_event_ts,
        _batch_id,
        row_number()
            over (
                partition by transfer_id
                order by
                    event_ts desc,
                    case status
                        when 'reversed'
                            then
                                1
                        when 'failed'
                            then
                                2
                        when 'completed'
                            then
                                3
                        when 'initiated'
                            then
                                4
                        else
                            5
                    end
                    asc,
                    _loaded_at desc
            ) as _state_rn
    from events
)

select
    r.transfer_id,
    r.sender_id_hash,
    r.recipient_account_hash,
    r.corridor,
    r.payout_partner_id,
    r.current_status,
    r.send_currency,
    r.receive_currency,
    r.send_amount_usd,
    r.fee_amount_usd,
    r.fx_rate_applied,
    m.initiated_at_utc,
    m.settled_at_utc,
    m.reversed_at_utc,
    m.failed_at_utc,
    r.latest_event_ts,
    m.latest_loaded_at_utc,
    m.total_valid_events,
    r._batch_id
from ranked_state as r
inner join milestones as m
    on r.transfer_id = m.transfer_id
where r._state_rn = 1
