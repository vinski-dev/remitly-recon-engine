{{ config(severity='warn') }}

-- Tier-1 Parity Assertion: Emits warning when uncategorized / critical dollar variance > $0.01
-- Downstream emit_break_triage_digest surfaces full break details in Airflow logs & Streamlit.
SELECT
    transfer_id,
    corridor,
    payout_partner_id,
    expected_net_principal_usd,
    actual_net_principal_usd,
    principal_variance_usd,
    reconciliation_status
FROM {{ ref('audit_recon_breaks') }}
WHERE severity_tier = 'TIER_1_CRITICAL_BREAK'
