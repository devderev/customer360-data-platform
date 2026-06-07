-- ============================================================
-- Customer 360 Analytics Layer — Gold Views
-- ============================================================

-- ─────────────────────────────────────────────────────────────
-- VIEW: Customer Lifetime Value (rolling 12 months)
-- ─────────────────────────────────────────────────────────────
CREATE OR ALTER VIEW vw_customer_ltv_12m AS
SELECT
    c.customer_sk,
    c.customer_nk,
    c.first_name + ' ' + c.last_name   AS customer_name,
    c.customer_segment,
    c.country_code,
    COUNT(DISTINCT fs.order_id)         AS total_orders,
    SUM(fs.net_revenue)                 AS total_revenue_12m,
    SUM(fs.gross_margin)                AS total_margin_12m,
    AVG(fs.net_revenue)                 AS avg_order_value,
    MAX(d.full_date)                    AS last_order_date,
    DATEDIFF(DAY, MAX(d.full_date), CAST(GETUTCDATE() AS DATE))
                                        AS days_since_last_order
FROM  DIM_CUSTOMER c
JOIN  FACT_SALES   fs ON fs.customer_sk    = c.customer_sk
JOIN  DIM_DATE     d  ON d.date_sk         = fs.order_date_sk
WHERE c.is_current = 1
  AND d.full_date  >= DATEADD(MONTH, -12, CAST(GETUTCDATE() AS DATE))
GROUP BY
    c.customer_sk,
    c.customer_nk,
    c.first_name,
    c.last_name,
    c.customer_segment,
    c.country_code;
GO

-- ─────────────────────────────────────────────────────────────
-- VIEW: Churn Risk Signals
-- ─────────────────────────────────────────────────────────────
CREATE OR ALTER VIEW vw_churn_risk_signals AS
WITH last_purchase AS (
    SELECT
        fs.customer_sk,
        MAX(d.full_date) AS last_order_date,
        COUNT(*)         AS total_orders
    FROM FACT_SALES fs
    JOIN DIM_DATE   d ON d.date_sk = fs.order_date_sk
    GROUP BY fs.customer_sk
),
support_burden AS (
    SELECT
        customer_sk,
        COUNT(*)                    AS ticket_count_6m,
        AVG(CAST(satisfaction_score AS FLOAT)) AS avg_csat
    FROM FACT_SUPPORT
    WHERE created_date_sk >= CAST(FORMAT(DATEADD(MONTH,-6,GETUTCDATE()),'yyyyMMdd') AS INT)
    GROUP BY customer_sk
)
SELECT
    c.customer_sk,
    c.customer_nk,
    c.first_name + ' ' + c.last_name    AS customer_name,
    c.customer_segment,
    lp.last_order_date,
    DATEDIFF(DAY, lp.last_order_date, GETUTCDATE())
                                        AS days_inactive,
    lp.total_orders,
    COALESCE(sb.ticket_count_6m, 0)     AS support_tickets_6m,
    sb.avg_csat,
    -- Simple rule-based risk score (0–100)
    CASE
        WHEN DATEDIFF(DAY, lp.last_order_date, GETUTCDATE()) > 180 THEN 80
        WHEN DATEDIFF(DAY, lp.last_order_date, GETUTCDATE()) > 90  THEN 50
        WHEN DATEDIFF(DAY, lp.last_order_date, GETUTCDATE()) > 45  THEN 25
        ELSE 10
    END
    + CASE WHEN COALESCE(sb.avg_csat, 5) <= 2 THEN 15 ELSE 0 END
    + CASE WHEN COALESCE(sb.ticket_count_6m, 0) > 5 THEN 5 ELSE 0 END
                                        AS churn_risk_score
FROM  DIM_CUSTOMER c
LEFT JOIN last_purchase  lp ON lp.customer_sk = c.customer_sk
LEFT JOIN support_burden sb ON sb.customer_sk = c.customer_sk
WHERE c.is_current = 1;
GO

-- ─────────────────────────────────────────────────────────────
-- VIEW: Campaign Attribution (last-touch)
-- ─────────────────────────────────────────────────────────────
CREATE OR ALTER VIEW vw_campaign_attribution AS
WITH conversions AS (
    SELECT
        fm.customer_sk,
        fm.campaign_id,
        fm.campaign_name,
        fm.channel,
        fm.revenue_attributed,
        fm.cost_attributed,
        d.full_date AS conversion_date
    FROM FACT_MARKETING fm
    JOIN DIM_DATE       d ON d.date_sk = fm.event_date_sk
    WHERE fm.is_conversion = 1
)
SELECT
    campaign_id,
    campaign_name,
    channel,
    COUNT(*)                            AS conversions,
    COUNT(DISTINCT customer_sk)         AS unique_customers,
    SUM(revenue_attributed)             AS total_revenue,
    SUM(cost_attributed)                AS total_cost,
    CASE WHEN SUM(cost_attributed) > 0
         THEN SUM(revenue_attributed) / SUM(cost_attributed)
         ELSE NULL END                  AS roas,              -- Return on Ad Spend
    CASE WHEN COUNT(*) > 0
         THEN SUM(cost_attributed) / COUNT(*)
         ELSE NULL END                  AS cost_per_conversion
FROM conversions
GROUP BY campaign_id, campaign_name, channel;
GO

-- ─────────────────────────────────────────────────────────────
-- VIEW: Support Cost Per Customer
-- ─────────────────────────────────────────────────────────────
CREATE OR ALTER VIEW vw_support_cost_per_customer AS
SELECT
    c.customer_sk,
    c.customer_nk,
    c.customer_segment,
    COUNT(st.support_sk)                AS total_tickets,
    AVG(st.time_to_resolve_hrs)         AS avg_resolution_hrs,
    SUM(st.time_to_resolve_hrs)         AS total_resolution_hrs,
    -- assume blended agent cost of $45/hr
    SUM(st.time_to_resolve_hrs) * 45    AS estimated_support_cost,
    AVG(CAST(st.satisfaction_score AS FLOAT))
                                        AS avg_csat
FROM  DIM_CUSTOMER c
JOIN  FACT_SUPPORT st ON st.customer_sk = c.customer_sk
WHERE c.is_current = 1
GROUP BY
    c.customer_sk,
    c.customer_nk,
    c.customer_segment;
GO

-- ─────────────────────────────────────────────────────────────
-- VIEW: Customer 360 — unified single row per customer
-- ─────────────────────────────────────────────────────────────
CREATE OR ALTER VIEW vw_customer_360 AS
SELECT
    c.customer_sk,
    c.customer_nk,
    c.first_name,
    c.last_name,
    c.email,
    c.customer_segment,
    c.country_code,
    r.region_name,
    r.sales_territory,
    -- Sales signals
    ltv.total_orders,
    ltv.total_revenue_12m,
    ltv.avg_order_value,
    ltv.last_order_date,
    -- Churn signals
    churn.churn_risk_score,
    churn.days_inactive,
    -- Support signals
    svc.total_tickets,
    svc.estimated_support_cost,
    svc.avg_csat,
    -- Derived health score (100 = healthiest)
    100
    - ISNULL(churn.churn_risk_score, 50)
    + CASE WHEN ISNULL(svc.avg_csat, 3) >= 4 THEN 10 ELSE 0 END
                                        AS customer_health_score
FROM DIM_CUSTOMER             c
LEFT JOIN DIM_REGION          r     ON r.region_sk     = c.region_sk
LEFT JOIN vw_customer_ltv_12m ltv   ON ltv.customer_sk = c.customer_sk
LEFT JOIN vw_churn_risk_signals churn ON churn.customer_sk = c.customer_sk
LEFT JOIN vw_support_cost_per_customer svc ON svc.customer_sk = c.customer_sk
WHERE c.is_current = 1;
GO
