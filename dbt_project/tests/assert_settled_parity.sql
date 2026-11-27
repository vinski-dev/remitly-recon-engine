-- Tier-1 Blocking Parity Assertion: Fails when uncategorized / critical dollar variance > $0.01
select transfer_id,
       corridor,
       payout_partner_id,
       expected_net_principal_usd,
       actual_net_principal_usd,
       principal_variance_usd,
       reconciliation_status
  from
   {{
         ref('audit_recon_breaks')
      }}
 where severity_tier = 'TIER_1_CRITICAL_BREAK'