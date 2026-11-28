# Step-by-Step Power BI Visual Builder Guide (`remitly-recon-engine`)

Open this file side-by-side with **Power BI Desktop** to drag and drop every relationship, DAX measure, and chart visual across the 3 dashboard pages.

---

## Step 0: Quick Check in Model View (15 Seconds)

1. Click the **Model view** icon (3 connected boxes on the left sidebar of Power BI Desktop).
2. Make sure `transfer_id` is connected across your tables:
   - Drag `transfer_id` from **`marts fct_transfers`** onto `transfer_id` in **`marts audit_recon_breaks`** (**1:1**, Single cross-filter direction).
   - Drag `transfer_id` from **`marts fct_transfers`** onto `transfer_id` in **`marts fct_ledger_entries`** (**1:\***, Single cross-filter direction).
3. Click back to **Report view** (the bar chart icon on the top-left sidebar).

---

## Step 1: Add 4 Core DAX Measures

In the **Data** pane on the right, right-click **`marts audit_recon_breaks`** -> **New measure**, and paste these one by one (press **Enter** after each):

### 1. `Tier-1 Critical Break Count`
```dax
Tier-1 Critical Break Count =
CALCULATE (
    COUNTROWS ( 'marts audit_recon_breaks' ),
    'marts audit_recon_breaks'[severity_tier] = "TIER_1_CRITICAL_BREAK"
)
```

### 2. `Tier-1 Variance Exposure (USD)`
```dax
Tier-1 Variance Exposure (USD) =
CALCULATE (
    SUM ( 'marts audit_recon_breaks'[principal_variance_usd] ),
    'marts audit_recon_breaks'[severity_tier] = "TIER_1_CRITICAL_BREAK"
)
```

### 3. `Accounting Close Status`
```dax
Accounting Close Status =
IF (
    [Tier-1 Critical Break Count] > 0,
    "BLOCKED — TIER-1 VARIANCE DETECTED",
    "READY FOR ACCOUNTING CLOSE"
)
```

### 4. `Ledger Net Signed Balance (USD)`
Right-click **`marts fct_ledger_entries`** -> **New measure**:
```dax
Ledger Net Signed Balance (USD) =
SUM ( 'marts fct_ledger_entries'[signed_amount_usd] )
```

*(For additional executive measures like `Net Reconciliation Match Rate %` and `First-Time Sender Share %`, see [`dax_measures.dax`](./dax_measures.dax)).*

---

## Step 2: Build Page 1 — Executive Corridor & Settlement Health
*(Matches your exact template screenshot layout)*

### Layout Map for Your Current Screenshot

```text
+-----------------------------------------------------------------------------------+
| [Top Blue Header]  Corridor Tile Slicer (1A)  |  (Optional) Date Range Slicer     |
+--------+-----------------+-----------------+------------------+-------------------+
| [Left  | Card 1 (1B)     | Card 2 (1B)     | Card 3 (1B)      | Card 4 (1B)       |
|  Pill  | Settled Volume  | Fee Revenue USD | Settled Transfers| Avg Settlement    |
|  Nav / | 2.23M           | 15.02K          | 4K               | 23.47 Mins        |
| Slicer]+-----------------+-----------------+------------------+-------------------+
|  Box]  | [Middle-Left Chart - 1C (DONE)]   | [Middle-Right Bar Chart - 1E]        |
|        | Daily Volume USD & 7D Avg         | Settled Volume by Payout Partner     |
|        | by settled_date_utc and corridor  | (or Breaks by Partner / Status)      |
|        +-----------------------------------+--------------------------------------+
|        | [Bottom Full-Width Table - 1D]                                           |
|        | Holiday Volume Spike Alert Table (or Actionable Break Triage Queue)      |
+--------+--------------------------------------------------------------------------+
```

### Visual 1A: Top Blue Header — Corridor Slicer *(Already Done in Screenshot!)*
- *Tip:* Stretch the slicer box wider horizontally so `GBP-INR`, `USD-PHP`, and `USD-MXN` sit in a single horizontal row, or move it to the right side of the dark blue header so you can put a Title Text Box on the left.

### Visual 1B: 4 Top KPI Cards *(Already Done in Screenshot!)*
- Card 1: `Settled Volume USD` (`2.23M`)
- Card 2: `Fee Revenue USD` (`15.02K`)
- Card 3: `Settled Transfers` (`4K`)
- Card 4: `Avg Settlement Mins` (`23.47`)

### Visual 1C: Middle-Left Chart — Daily Volume vs. 7D Baseline *(Already Done in Screenshot!)*
- Shows the orange `USD-PHP` holiday surge on `Nov 24` crossing the purple `trailing_7d_avg_volume_usd` line.

### Visual 1E: Middle-Right Placeholder (Clustered Horizontal Bar Chart)
Click the **empty bar chart placeholder on the middle-right** of your screenshot and drag from **`marts fct_transfers`**:
- **Y-axis:** `payout_partner_id`
- **X-axis:** `send_amount_usd` (Sum)
- **Legend:** `corridor`
- **Filters on this visual (in the Filters pane):** Drag `current_status` -> check **`completed`** -> click **Apply filter**.
*(Alternative if you want Break Triage on this same page: drag from **`marts audit_recon_breaks`** -> **Y-axis:** `payout_partner_id`, **X-axis:** `principal_variance_usd`, **Legend:** `severity_tier`).*

### Visual 1D: Bottom Full-Width Placeholder (Table — Currently Selected in Your Screenshot)
Since that bottom table placeholder is already selected in your screenshot, drag these columns into the **Columns** well:

- **Option 1 — Corridor Daily Health & Spike Audit Table (from `marts mart_corridor_daily_health`):**
  1. `corridor`
  2. `settled_date_utc` *(click dropdown arrow -> choose `settled_date_utc`, not Date Hierarchy)*
  3. `settled_transfer_count`
  4. `daily_volume_usd`
  5. `trailing_7d_avg_volume_usd`
  6. `volume_spike_ratio`
  7. `is_volume_spike_alert`
  *(Click the `volume_spike_ratio` column header to sort descending so the `3.21x` `USD-PHP` spike on `2026-11-24` sits at the very top).*

- **Option 2 — Actionable Reconciliation Break Queue (from `marts audit_recon_breaks`):**
  1. `severity_tier`
  2. `reconciliation_status`
  3. `transfer_id`
  4. `corridor`
  5. `payout_partner_id`
  6. `expected_net_principal_usd`
  7. `actual_net_principal_usd`
  8. `principal_variance_usd`
  9. `initiated_at_utc`
  10. `settled_at_utc`

### Far-Left Vertical Pill Box (Tall Rounded Rectangle on the Left)
You can place vertical slicers inside that left sidebar container:
1. Click inside the tall left rounded box -> click **Slicer** in **Visualizations**.
2. Drag **`marts fct_transfers` -> `payout_partner_id`** (or `current_status`) into **Field** to filter the page by partner or transfer status.

---

## Step 3: Build Page 2 — Tier-1 & Tier-2 Break Triage Queue
*(Click **`+`** at the bottom to add a page and name it **`2. Break Triage`**)*

### Visual 2A: Accounting Close Status Banner & KPI Cards
Create 4 **Card** visuals across the top:
- **Card 1 (Banner):** Drag your **`Accounting Close Status`** measure into **Fields** (shows `"BLOCKED — TIER-1 VARIANCE DETECTED"`).
- **Card 2:** Drag **`Tier-1 Critical Break Count`** into **Fields**.
- **Card 3:** Drag **`Tier-1 Variance Exposure (USD)`** into **Fields**.
- **Card 4 (Total Discrepancies):** Drag **`marts audit_recon_breaks` -> `transfer_id`** into **Fields** (set aggregation to **Count**).

### Visual 2B: Breaks by Severity Tier & Root Cause (Bar Chart)
1. Click empty canvas -> select **Clustered bar chart**.
2. Drag from **`marts audit_recon_breaks`**:
   - **Y-axis:** `reconciliation_status`
   - **X-axis:** `transfer_id` *(set aggregation to **Count**)*
   - **Legend:** `severity_tier`

### Visual 2C: Dollar Variance by Payout Partner (Column Chart)
1. Click empty canvas -> select **Clustered column chart**.
2. Drag from **`marts audit_recon_breaks`**:
   - **X-axis:** `payout_partner_id`
   - **Y-axis:** `principal_variance_usd` (Sum)
   - **Legend:** `corridor`

### Visual 2D: Actionable Break Triage Queue (Full Bottom Table)
1. Click empty canvas -> select **Table** (stretch across the bottom half of the page).
2. Drag from **`marts audit_recon_breaks`** into **Columns** in this exact order:
   - `severity_tier`
   - `reconciliation_status`
   - `transfer_id`
   - `corridor`
   - `payout_partner_id`
   - `expected_net_principal_usd` (Sum)
   - `actual_net_principal_usd` (Sum)
   - `principal_variance_usd` (Sum)
   - `initiated_at_utc`
   - `settled_at_utc`
   - `first_posted_at_utc`
3. Click the **`principal_variance_usd`** column header in the table to sort descending by the largest dollar break.

---

## Step 4: Build Page 3 — Double-Entry Ledger Zero-Sum Audit
*(Click **`+`** at the bottom to add a page and name it **`3. Ledger Audit`**)*

### Visual 3A: Zero-Sum Proof Card
1. Add a **Card** visual at the top-left.
2. Drag your **`Ledger Net Signed Balance (USD)`** measure (or `marts fct_ledger_entries` -> `signed_amount_usd` set to **Sum**).
   > **What to look for:** It displays **`0.00`**, proving that across every debit (`D = +`) and credit (`C = -`) entry in the warehouse, the double-entry general ledger is 100% balanced.

### Visual 3B: General Ledger Volume by Account Code & Entry Type
1. Select **Clustered column chart**.
2. Drag from **`marts fct_ledger_entries`**:
   - **X-axis:** `account_code` (`1010_CASH_CLEARING`, `2010_PARTNER_PAYABLE`, `4010_FEE_REVENUE`)
   - **Y-axis:** `amount_usd` (Sum)
   - **Legend:** `entry_type` (`SETTLEMENT` vs. `REVERSAL`)

### Visual 3C: Transfer-Level Double-Entry Inspector Table
1. Add a **Slicer** for **`marts fct_ledger_entries` -> `transfer_id`** (enable Search in the slicer menu `...` -> **Search**).
2. Add a **Table** visual with columns from **`marts fct_ledger_entries`**:
   - `transfer_id`
   - `ledger_entry_id`
   - `posted_at_utc`
   - `entry_type`
   - `account_code`
   - `dc_flag`
   - `amount_usd`
   - `signed_amount_usd`
3. Click or search any `transfer_id` (such as a reversed transfer or a Tier-1 under-posted transfer) to inspect its exact debit and credit lines and verify they sum to `$0.00`.

---

## Step 5: How to Create (or Duplicate) the Report Template & Shape Placeholders

### Shortcut: Reuse Your Page 1 Template for Pages 2 & 3 (5 Seconds)
Instead of redrawing the blue header and rounded card borders on Page 2 and Page 3:
1. Right-click your **`1. Corridor Health`** tab at the bottom of Power BI Desktop -> click **Duplicate page**.
2. Rename the duplicated tab to **`2. Break Triage`**.
3. Click each chart/card inside the rounded shape boxes and swap its fields for the Page 2 fields (from `marts audit_recon_breaks`) — all your background shapes, shadows, and borders stay perfectly aligned!
4. Repeat once more for **`3. Ledger Audit`**.

---

### How to Build Shape Placeholders from Scratch in Power BI Desktop

#### 1. Add the Background Canvas Color
1. Click on empty canvas (make sure no visual is selected).
2. In the **Visualizations** pane, click **Format your report page** (paintbrush icon) -> **Canvas background**.
3. Set **Color** to a soft light grey (`#F4F6F8`) and set **Transparency** to **`0%`**.

#### 2. Add the Top Header Banner & Left Sidebar Pill
1. On the top ribbon, click **Insert -> Shapes -> Rectangle** (for the top banner) or **Rounded Rectangle** (for the left vertical pill and card containers).
2. Drag the top rectangle across the top of the page (`Width: 1280px`, `Height: ~85px`).
3. In the **Format shape** pane on the right:
   - **Shape -> Rounded corners:** Set to `0 px` for the top header banner, or `12 px – 15 px` for the left sidebar pill and card containers.
   - **Style -> Fill:** Set to Dark Teal/Navy (`#0D5C75`) for the top header, or White (`#FFFFFF`) for card/chart containers.
   - **Style -> Border:** Set to `#0D5C75` (or light grey `#E0E4E8`) with `1.5 px` width.
   - **Style -> Shadow:** Turn **On** (subtle drop shadow makes white containers pop off the grey canvas).

#### 3. Layer Empty Chart Placeholders on Top of the Shapes
1. Once your white rounded-rectangle shapes are positioned, click **Format** on the top ribbon -> **Send backward -> Send to back** so shapes never cover your charts.
2. Click an empty spot (or make sure no shape is selected), then click a visual icon in **Visualizations** (e.g., **Card**, **Clustered bar chart**, or **Table**).
3. Drag and resize the empty grey visual placeholder box so it sits neatly inside your rounded-rectangle shape border.
4. In the visual's **Format visual -> General -> Effects**:
   - Turn **Background** to **Off** (transparent) so the rounded corners and border of your underlying shape show through cleanly.

#### 4. Lock the Background Shapes So They Don't Shift When Clicking Charts
1. On the top ribbon, click **View -> Selection** (opens the Selection pane on the right).
2. Hold `Ctrl` and select all your background `Shape` items -> right-click -> **Group -> Group** (name the group `Background Template`).
3. Click the **Lock** icon (or keep `Background Template` at the bottom of the layer order in the **Layer order** tab) so clicking charts never accidentally drags the background shapes.

---

## Step 6: How to Format KPI Cards in Power BI Desktop

Select any **Card** visual on your canvas, then click the **Format your visual** icon (the **paintbrush** at the top of the **Visualizations** pane).

### 1. Format the Big Number (Callout Value)
Under the **Visual** tab in the Format pane, expand **Callout value**:
- **Font:** `Segoe UI Semibold` (or `DIN`), size **`28 pt – 32 pt`**, **Bold**.
- **Color:** Dark Slate (`#1E293B`) for normal metrics, or Crimson Red (`#DC2626`) for `Tier-1 Critical Break Count` / `Tier-1 Variance Exposure (USD)`.
- **Display units:**
  - Use **`Auto`** (or **`Millions` / `Thousands`**) for `Settled Volume USD` (`$2.23M`) and `Fee Revenue USD` (`$15.02K`).
  - Use **`None`** for exact counts like `Settled Transfers` (`4,102` instead of `4K`) and `Tier-1 Critical Break Count` (`19`).
- **Value decimal places:** Set to **`2`** for USD currency and `Avg Settlement Mins` (`23.47`), or **`0`** for integer transfer/break counts.

### 2. Add the `$` Currency Sign or `,` Thousands Comma
To make `2.23M` display as **`$2.23M`** and `4K` display as **`4,102`**:
1. Click the field or measure name in the **Data** pane on the far right (e.g., `daily_volume_usd`, `daily_fee_revenue_usd`, or `Tier-1 Variance Exposure (USD)`).
2. A **Column tools** (or **Measure tools**) ribbon appears at the very top of Power BI Desktop.
3. In the **Formatting** section of that top ribbon:
   - Click the **`$`** icon (Format: **Currency**) for dollar columns (`daily_volume_usd`, `daily_fee_revenue_usd`, `principal_variance_usd`, `Ledger Net Signed Balance (USD)`).
   - Click the **`,`** icon (Whole number with comma separator) for count columns (`settled_transfer_count`).

### 3. Clean Up the Card Label (Category Label vs. Title)
By default, Power BI puts a small grey label *below* the big number ("Category label"). To move the label cleanly to the **top** of the card:
1. Under **Format visual -> Visual**, toggle **Category label** to **Off**.
2. Switch to **Format visual -> General** and toggle **Title** to **On**.
3. Expand **Title**:
   - **Text:** Type a clean name (e.g., `SETTLED VOLUME (USD)`, `FEE REVENUE (USD)`, `SETTLED TRANSFERS`, `AVG SETTLEMENT (MINS)`).
   - **Font:** `Segoe UI Semibold`, size **`10 pt – 11 pt`**, Text color: Muted Grey (`#64748B`).
   - **Horizontal alignment:** Left (or Center to match your Callout value).

### 4. Rounded Borders, White Fill & Drop Shadow (Card Container)
Still under **Format visual -> General**, expand **Effects**:
- **Background:** **On** -> Color: White (`#FFFFFF`), Transparency: `0%`.
- **Visual border:** **On** -> Color: Light Grey (`#E2E8F0`) or Teal (`#0D5C75`), **Rounded corners:** **`10 px – 12 px`**.
- **Shadow:** **On** -> Color: `#000000`, Transparency: **`85% – 90%`**, Position: `Bottom right` (or `Outer`).

### 5. Copy Card Formatting to All Other Cards in 1 Click (`Format Painter`)
Once **Card 1** looks sharp, don't repeat those clicks on Cards 2, 3, and 4:
1. Click your formatted **Card 1**.
2. On the top **Home** ribbon, click **Format painter** (the wide paintbrush icon on the far left).
3. Click **Card 2** — it instantly copies the exact font sizes, rounded corners, border, and shadow! Repeat for Cards 3 and 4.
