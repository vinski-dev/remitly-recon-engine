{{
    config(
        materialized='table',
        on_schema_change='fail'
    )
}}

WITH corridor_daily AS (
    SELECT
        corridor,
        DATE(settled_at_utc) AS settled_date_utc,
        COUNT(*) AS settled_transfer_count,
        SUM(send_amount_usd) AS daily_volume_usd,
        SUM(fee_amount_usd) AS daily_fee_revenue_usd,
        ROUND(AVG(settlement_duration_minutes), 2) AS avg_settlement_minutes
    FROM {{ ref('fct_transfers') }}
    WHERE
        current_status = 'completed'
        AND settled_at_utc IS NOT NULL
    GROUP BY 1, 2
),

rolling_baselines AS (
    SELECT
        corridor,
        settled_date_utc,
        settled_transfer_count,
        daily_volume_usd,
        daily_fee_revenue_usd,
        avg_settlement_minutes,
        AVG(daily_volume_usd) OVER (
            PARTITION BY corridor
            ORDER BY settled_date_utc ASC
            ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING
        ) AS trailing_7d_avg_volume_usd,
        COUNT(daily_volume_usd) OVER (
            PARTITION BY corridor
            ORDER BY settled_date_utc ASC
            ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING
        ) AS trailing_days_count
    FROM corridor_daily
)

SELECT
    corridor,
    settled_date_utc,
    settled_transfer_count,
    daily_volume_usd,
    daily_fee_revenue_usd,
    avg_settlement_minutes,
    ROUND(COALESCE(trailing_7d_avg_volume_usd, daily_volume_usd), 2) AS trailing_7d_avg_volume_usd,
    ROUND(
        daily_volume_usd / NULLIF(trailing_7d_avg_volume_usd, 0),
        2
    ) AS volume_spike_ratio,
    CASE
        WHEN
            trailing_days_count >= 5
            AND daily_volume_usd > 2.5 * trailing_7d_avg_volume_usd
            THEN TRUE
        ELSE FALSE
    END AS is_volume_spike_alert
FROM rolling_baselines
