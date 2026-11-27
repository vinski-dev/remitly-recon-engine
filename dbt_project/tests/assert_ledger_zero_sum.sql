-- Tier-1 Blocking Invariant: Every transfer's double-entry postings must sum to $0.00
select transfer_id,
       sum(signed_amount_usd) as net_debit_credit_imbalance_usd
  from {{ ref('fct_ledger_entries') }}
 group by 1
having abs(sum(signed_amount_usd)) > 0.00