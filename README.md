# Remitly Reconciliation Insights & Analytics Engine (`remitly-recon-engine`)

End-to-end cross-border payment and accounting ledger reconciliation platform demonstrating:
- **Idempotent Ingestion & Chaos Simulation:** Synthetic corridor transfers (`USD->PHP`, `GBP->INR`, `USD->MXN`) with injected duplicate webhooks, out-of-order terminal reversals, cutoff lags, and FX rounding breaks.
- **Multi-Grain dbt Modeling:** Accumulating snapshot (`fct_transfers`), append-only accounting ledger (`fct_ledger_entries`), and `FULL OUTER JOIN` transaction-grain variance audit (`int_recon_transfer_vs_ledger`).
- **Tiered Data Quality & Alerting:** Blocking Tier-1 accounting invariants (`debit - credit = $0.00`, penny-level parity) vs. seasonality-aware Tier-2 corridor spike detection.
- **Sandboxed AI Triage Agent & Eval Harness:** Read-only root-cause investigator evaluated against a golden benchmark dataset with strict Human-in-the-Loop (HITL) governance.
