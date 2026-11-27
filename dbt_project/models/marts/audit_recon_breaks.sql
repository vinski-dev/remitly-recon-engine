{{
    config(
        materialized='table',
        on_schema_change='fail'
    )
}}

SELECT
    transfer_id,
    corridor,
    payout_partner_id,
    current_status,
    initiated_at_utc,
    settled_at_utc,
    first_posted_at_utc,
    expected_net_principal_usd,
    actual_net_principal_usd,
    principal_variance_usd,
    reconciliation_status,
    CASE
        WHEN reconciliation_status IN ('1_PARTNER_UNDERPOSTING_OR_FX_BREAK', '3_MISSING_LEDGER_POSTING', '4_ORPHAN_LEDGER_ENTRY')
            THEN 'TIER_1_CRITICAL_BREAK'
        WHEN reconciliation_status = '2_TIMING_CUTOFF_SHIFT'
            THEN 'TIER_2_TIMING_EXPLAINED'
        ELSE 'INFO'
    END AS severity_tier,
    CURRENT_TIMESTAMP AT TIME ZONE 'UTC' AS detected_at_utc
FROM {{ ref('int_recon_transfer_vs_ledger') }}
WHERE reconciliation_status NOT IN ('0_MATCHED', '0_MATCHED_UNSETTLED')
