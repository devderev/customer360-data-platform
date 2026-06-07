# Data Dictionary — Customer 360 Data Platform

## DIM_CUSTOMER (SCD Type 2)

| Column | Type | Description |
|--------|------|-------------|
| customer_sk | BIGINT | Surrogate key (auto-increment). Used as FK in all fact tables. |
| customer_nk | VARCHAR(50) | Natural key from source system (e.g. `CRM-000123`). |
| source_system | VARCHAR(20) | Originating system: `CRM` or `ERP`. |
| first_name | NVARCHAR(100) | Customer first name. |
| last_name | NVARCHAR(100) | Customer last name. |
| email | VARCHAR(254) | Primary email address. |
| customer_segment | VARCHAR(30) | Business tier: `PLATINUM`, `GOLD`, `SILVER`, `BRONZE`. |
| valid_from | DATETIME2 | When this version of the record became active. |
| valid_to | DATETIME2 | When this version expired. `9999-12-31` = currently active. |
| is_current | BIT | `1` = active version. Always filter on this for current state. |
| row_hash | CHAR(64) | SHA-256 of all tracked SCD2 columns. Used to detect changes. |

**SCD2 query pattern:**
```sql
SELECT * FROM DIM_CUSTOMER WHERE is_current = 1;          -- current state
SELECT * FROM DIM_CUSTOMER WHERE customer_nk = 'CRM-001'; -- full history
```

---

## FACT_SALES

| Column | Type | Description |
|--------|------|-------------|
| sale_sk | BIGINT | Surrogate key. |
| order_id | VARCHAR(50) | Source order identifier. |
| customer_sk | BIGINT | FK → DIM_CUSTOMER. Points to the version active at order time. |
| product_sk | BIGINT | FK → DIM_PRODUCT. |
| gross_revenue | DECIMAL(18,4) | `quantity × unit_price` before discounts. |
| net_revenue | DECIMAL(18,4) | `gross_revenue × (1 - discount_pct/100)`. |
| gross_margin | DECIMAL(18,4) | `net_revenue - (quantity × unit_cost)`. |

---

## Gold Layer Views

| View | Purpose |
|------|---------|
| `vw_customer_ltv_12m` | Revenue, margin, order count per customer, last 12 months. |
| `vw_churn_risk_signals` | Days inactive + support burden → risk score 0–100. |
| `vw_campaign_attribution` | Last-touch attribution: conversions, ROAS, CPC per campaign. |
| `vw_support_cost_per_customer` | Ticket volume × resolution time × blended agent rate. |
| `vw_customer_360` | One row per current customer combining all signals above. |

---

## Medallion Layers

```
Bronze  = raw, immutable, append-only  (parquet/delta, source schema)
Silver  = cleansed, deduplicated       (delta, standardised schema)
Gold    = star schema, business logic  (delta/SQL, analytics-ready)
```
