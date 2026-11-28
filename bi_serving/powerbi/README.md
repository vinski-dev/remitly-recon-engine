# Power BI Serving Layer Guide (`remitly-recon-engine`)

This directory contains everything needed to connect **Power BI Desktop** directly to the PostgreSQL `marts` serving layer using the least-privilege `recon_agent_readonly` role (or offline CSV extracts).

---

## 1. Connect Power BI Desktop to PostgreSQL (Live / Import)

### Option A: One-Click `.pbids` Launcher (Recommended)
1. Ensure PostgreSQL is running (`localhost:5432`) and dbt models are built (`dbt run --project-dir dbt_project`).
2. Double-click [`remitly_recon_marts.pbids`](./remitly_recon_marts.pbids) in Windows Explorer (or open it from Power BI Desktop via **File -> Open**).
3. When prompted for credentials, select **Database** authentication:
   - **User name:** `recon_agent_readonly`
   - **Password:** `change_me_readonly` *(or your `.env` `RECON_AGENT_PASSWORD`)*
   - *(Tip: If Power BI warns that the local PostgreSQL server certificate is not encrypted, click **OK / Continue** to use an unencrypted local connection, or uncheck "Encrypt connections" in **File -> Options and settings -> Data source settings -> localhost:5432 -> Edit Permissions**).*
4. In the **Navigator** window, expand the **`marts`** schema and check all 4 contracted tables:
   - `marts.fct_transfers`
   - `marts.fct_ledger_entries`
   - `marts.audit_recon_breaks`
   - `marts.mart_corridor_daily_health`
5. Choose **Import** (fastest in-memory VertiPaq performance) or **DirectQuery** (real-time live warehouse queries bounded by `statement_timeout = '15s'`).

### Option B: Read-Only CSV Extract Fallback
If your Windows workstation does not have the Npgsql PostgreSQL provider configured for Power BI Desktop, generate fresh read-only extracts directly from the warehouse:
```powershell
python -m bi_serving.export_bi_extracts --output-dir data/bi_extracts
```
Then in Power BI Desktop, click **Get Data -> Text/CSV** and load the 4 files from `data/bi_extracts/`.

---

## 2. Star-Schema Model Relationships (Power BI Model View)

In Power BI Desktop's **Model View**, configure the following relationships around `marts.fct_transfers` (the central `transfer_id` grain spine):

```mermaid
erDiagram
    FCT_TRANSFERS ||--o| AUDIT_RECON_BREAKS : "transfer_id (1 : 0..1)"
    FCT_TRANSFERS ||--o{ FCT_LEDGER_ENTRIES : "transfer_id (1 : Many)"
    MART_CORRIDOR_DAILY_HEALTH }o--o{ FCT_TRANSFERS : "corridor + settled_date_utc"
```

| From Table (Column) | To Table (Column) | Cardinality | Cross-Filter Direction | Active |
| :--- | :--- | :--- | :--- | :--- |
| `marts.fct_transfers` (`transfer_id`) | `marts.audit_recon_breaks` (`transfer_id`) | **One-to-One (`1:1`)** | Single (`fct_transfers` -> `audit_recon_breaks`) | Yes |
| `marts.fct_transfers` (`transfer_id`) | `marts.fct_ledger_entries` (`transfer_id`) | **One-to-Many (`1:*`)** | Single (`fct_transfers` -> `fct_ledger_entries`) | Yes |

> **Governance Note:** Avoid bidirectional (`Both`) cross-filtering between `fct_ledger_entries` and `audit_recon_breaks` so double-entry line counts never inflate transfer-grain variance totals.

---

## 3. Recommended 3-Page Power BI Report Layout

Copy and paste the measures from [`dax_measures.dax`](./dax_measures.dax) into a dedicated `_Measures` table in Power BI Desktop.

### Page 1: Executive Corridor & Settlement Health
- **Top KPI Cards:** `Total Settled Volume (USD)`, `Total Fee Revenue (USD)`, `Settled Transfer Count`, `Net Reconciliation Match Rate %`, `Avg Settlement Duration (Mins)`.
- **Line & Clustered Column Chart:** `settled_date_utc` on X-axis; `daily_volume_usd` (bars) vs. `trailing_7d_avg_volume_usd` (line) from `marts.mart_corridor_daily_health`, faceted by `corridor` (`USD-PHP`, `GBP-INR`, `USD-MXN`).
- **Holiday Surge Callout Table:** Filtered to `is_volume_spike_alert = TRUE` highlighting the `3.2x` `USD-PHP` surge on Day 9 (`2026-11-24`).

### Page 2: Tier-1 & Tier-2 Reconciliation Break Triage
- **Status Banner Card:** `Accounting Close Status` (Red when `Tier-1 Critical Break Count > 0`).
- **KPI Cards:** `Tier-1 Critical Break Count`, `Tier-1 Variance Exposure (USD)`, `Tier-2 Timing Shift Count`.
- **Donut / Bar Chart:** `Total Break Count` and `principal_variance_usd` broken down by `severity_tier` and `reconciliation_status` (`1_PARTNER_UNDERPOSTING_OR_FX_BREAK` vs. `2_TIMING_CUTOFF_SHIFT`).
- **Actionable Break Queue Matrix:** Columns: `transfer_id`, `corridor`, `payout_partner_id`, `expected_net_principal_usd`, `actual_net_principal_usd`, `principal_variance_usd`, `initiated_at_utc`, `settled_at_utc`, `first_posted_at_utc`.

### Page 3: Double-Entry Ledger & Audit Drill-Through
- **Zero-Sum Invariant Card:** `Ledger Net Signed Balance (USD)` (`$0.00`) and `Ledger Zero-Sum Health Status`.
- **Account Balance Breakdown:** Bar chart of `amount_usd` by `account_code` (`1010_CASH_CLEARING`, `2010_PARTNER_PAYABLE`, `4010_FEE_REVENUE`) and `entry_type` (`SETTLEMENT` vs. `REVERSAL`).
- **Drill-Through Table:** Right-click any `transfer_id` on Page 2 to drill through to Page 3 and inspect its exact debit (`D`) and credit (`C`) lines in `marts.fct_ledger_entries`.
