-- ============================================================
-- Customer 360 Data Platform — DDL
-- Compatible with: Azure Synapse Analytics / SQL Server 2019+
-- Author: Senior Data Engineer reference implementation
-- ============================================================

-- ─────────────────────────────────────────────────────────────
-- DIMENSION: DIM_CUSTOMER  (SCD Type 2)
-- ─────────────────────────────────────────────────────────────
CREATE TABLE DIM_CUSTOMER (
    customer_sk         BIGINT          NOT NULL IDENTITY(1,1),   -- surrogate key
    customer_nk         VARCHAR(50)     NOT NULL,                  -- natural key (from source)
    source_system       VARCHAR(20)     NOT NULL,                  -- CRM | ERP
    first_name          NVARCHAR(100)   NOT NULL,
    last_name           NVARCHAR(100)   NOT NULL,
    email               VARCHAR(254)    NOT NULL,
    phone               VARCHAR(30)         NULL,
    address_line1       NVARCHAR(200)       NULL,
    city                NVARCHAR(100)       NULL,
    country_code        CHAR(2)             NULL,
    region_sk           BIGINT              NULL,
    customer_segment    VARCHAR(30)         NULL,   -- PLATINUM | GOLD | SILVER | BRONZE
    account_manager     NVARCHAR(100)       NULL,
    -- SCD Type 2 control columns
    valid_from          DATETIME2(0)    NOT NULL,
    valid_to            DATETIME2(0)    NOT NULL DEFAULT '9999-12-31',
    is_current          BIT             NOT NULL DEFAULT 1,
    row_hash            CHAR(64)        NOT NULL,   -- SHA-256 of tracked attributes
    created_at          DATETIME2(0)    NOT NULL DEFAULT SYSUTCDATETIME(),
    updated_at          DATETIME2(0)    NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT PK_DIM_CUSTOMER PRIMARY KEY (customer_sk)
);

CREATE INDEX IX_DIM_CUSTOMER_NK_CURRENT
    ON DIM_CUSTOMER (customer_nk, is_current);

CREATE INDEX IX_DIM_CUSTOMER_EMAIL
    ON DIM_CUSTOMER (email, is_current);

-- ─────────────────────────────────────────────────────────────
-- DIMENSION: DIM_PRODUCT  (SCD Type 1 — overwrite)
-- ─────────────────────────────────────────────────────────────
CREATE TABLE DIM_PRODUCT (
    product_sk          BIGINT          NOT NULL IDENTITY(1,1),
    product_nk          VARCHAR(50)     NOT NULL,
    product_name        NVARCHAR(200)   NOT NULL,
    product_category    VARCHAR(100)        NULL,
    product_subcategory VARCHAR(100)        NULL,
    unit_cost           DECIMAL(18,4)       NULL,
    unit_price          DECIMAL(18,4)       NULL,
    is_active           BIT             NOT NULL DEFAULT 1,
    created_at          DATETIME2(0)    NOT NULL DEFAULT SYSUTCDATETIME(),
    updated_at          DATETIME2(0)    NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT PK_DIM_PRODUCT PRIMARY KEY (product_sk)
);

CREATE UNIQUE INDEX UX_DIM_PRODUCT_NK ON DIM_PRODUCT (product_nk);

-- ─────────────────────────────────────────────────────────────
-- DIMENSION: DIM_REGION
-- ─────────────────────────────────────────────────────────────
CREATE TABLE DIM_REGION (
    region_sk           BIGINT          NOT NULL IDENTITY(1,1),
    region_code         VARCHAR(20)     NOT NULL,
    region_name         NVARCHAR(100)   NOT NULL,
    sub_region          NVARCHAR(100)       NULL,
    country_code        CHAR(2)         NOT NULL,
    country_name        NVARCHAR(100)   NOT NULL,
    sales_territory     NVARCHAR(100)       NULL,
    CONSTRAINT PK_DIM_REGION PRIMARY KEY (region_sk)
);

CREATE UNIQUE INDEX UX_DIM_REGION_CODE ON DIM_REGION (region_code);

-- ─────────────────────────────────────────────────────────────
-- DIMENSION: DIM_DATE  (pre-populated calendar)
-- ─────────────────────────────────────────────────────────────
CREATE TABLE DIM_DATE (
    date_sk             INT             NOT NULL,   -- YYYYMMDD
    full_date           DATE            NOT NULL,
    day_of_week         TINYINT         NOT NULL,
    day_name            VARCHAR(10)     NOT NULL,
    day_of_month        TINYINT         NOT NULL,
    day_of_year         SMALLINT        NOT NULL,
    week_of_year        TINYINT         NOT NULL,
    month_num           TINYINT         NOT NULL,
    month_name          VARCHAR(10)     NOT NULL,
    quarter_num         TINYINT         NOT NULL,
    year_num            SMALLINT        NOT NULL,
    is_weekend          BIT             NOT NULL,
    is_holiday          BIT             NOT NULL DEFAULT 0,
    CONSTRAINT PK_DIM_DATE PRIMARY KEY (date_sk)
);

-- ─────────────────────────────────────────────────────────────
-- FACT: FACT_SALES
-- ─────────────────────────────────────────────────────────────
CREATE TABLE FACT_SALES (
    sale_sk             BIGINT          NOT NULL IDENTITY(1,1),
    order_id            VARCHAR(50)     NOT NULL,
    order_line_id       VARCHAR(50)     NOT NULL,
    customer_sk         BIGINT          NOT NULL,
    product_sk          BIGINT          NOT NULL,
    region_sk           BIGINT          NOT NULL,
    order_date_sk       INT             NOT NULL,
    ship_date_sk        INT                 NULL,
    quantity            INT             NOT NULL,
    unit_price          DECIMAL(18,4)   NOT NULL,
    unit_cost           DECIMAL(18,4)   NOT NULL,
    discount_pct        DECIMAL(5,2)    NOT NULL DEFAULT 0,
    gross_revenue       DECIMAL(18,4)   NOT NULL,   -- qty * unit_price
    net_revenue         DECIMAL(18,4)   NOT NULL,   -- gross - discount
    gross_margin        DECIMAL(18,4)   NOT NULL,   -- net_revenue - (qty * unit_cost)
    source_system       VARCHAR(20)     NOT NULL DEFAULT 'ERP',
    loaded_at           DATETIME2(0)    NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT PK_FACT_SALES PRIMARY KEY (sale_sk),
    CONSTRAINT FK_FACT_SALES_CUSTOMER FOREIGN KEY (customer_sk) REFERENCES DIM_CUSTOMER(customer_sk),
    CONSTRAINT FK_FACT_SALES_PRODUCT  FOREIGN KEY (product_sk)  REFERENCES DIM_PRODUCT(product_sk),
    CONSTRAINT FK_FACT_SALES_REGION   FOREIGN KEY (region_sk)   REFERENCES DIM_REGION(region_sk),
    CONSTRAINT FK_FACT_SALES_DATE     FOREIGN KEY (order_date_sk) REFERENCES DIM_DATE(date_sk)
);

CREATE INDEX IX_FACT_SALES_CUSTOMER ON FACT_SALES (customer_sk);
CREATE INDEX IX_FACT_SALES_DATE     ON FACT_SALES (order_date_sk);

-- ─────────────────────────────────────────────────────────────
-- FACT: FACT_SUPPORT
-- ─────────────────────────────────────────────────────────────
CREATE TABLE FACT_SUPPORT (
    support_sk          BIGINT          NOT NULL IDENTITY(1,1),
    ticket_id           VARCHAR(50)     NOT NULL,
    customer_sk         BIGINT          NOT NULL,
    region_sk           BIGINT          NOT NULL,
    created_date_sk     INT             NOT NULL,
    resolved_date_sk    INT                 NULL,
    channel             VARCHAR(30)         NULL,   -- EMAIL | PHONE | CHAT | PORTAL
    priority            VARCHAR(20)         NULL,   -- LOW | MEDIUM | HIGH | CRITICAL
    category            VARCHAR(100)        NULL,
    status              VARCHAR(30)     NOT NULL,   -- OPEN | IN_PROGRESS | RESOLVED | CLOSED
    satisfaction_score  TINYINT             NULL,   -- 1–5 CSAT
    time_to_resolve_hrs DECIMAL(10,2)       NULL,
    agent_id            VARCHAR(50)         NULL,
    loaded_at           DATETIME2(0)    NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT PK_FACT_SUPPORT PRIMARY KEY (support_sk),
    CONSTRAINT FK_FACT_SUPPORT_CUSTOMER FOREIGN KEY (customer_sk) REFERENCES DIM_CUSTOMER(customer_sk),
    CONSTRAINT FK_FACT_SUPPORT_REGION   FOREIGN KEY (region_sk)   REFERENCES DIM_REGION(region_sk),
    CONSTRAINT FK_FACT_SUPPORT_DATE     FOREIGN KEY (created_date_sk) REFERENCES DIM_DATE(date_sk)
);

-- ─────────────────────────────────────────────────────────────
-- FACT: FACT_MARKETING
-- ─────────────────────────────────────────────────────────────
CREATE TABLE FACT_MARKETING (
    marketing_sk        BIGINT          NOT NULL IDENTITY(1,1),
    campaign_id         VARCHAR(50)     NOT NULL,
    customer_sk         BIGINT          NOT NULL,
    region_sk           BIGINT          NOT NULL,
    event_date_sk       INT             NOT NULL,
    channel             VARCHAR(50)         NULL,   -- EMAIL | PAID_SEARCH | SOCIAL | DISPLAY
    campaign_name       NVARCHAR(200)       NULL,
    event_type          VARCHAR(30)     NOT NULL,   -- SEND | OPEN | CLICK | CONVERT | UNSUBSCRIBE
    is_conversion       BIT             NOT NULL DEFAULT 0,
    revenue_attributed  DECIMAL(18,4)       NULL,
    cost_attributed     DECIMAL(18,4)       NULL,
    loaded_at           DATETIME2(0)    NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT PK_FACT_MARKETING PRIMARY KEY (marketing_sk),
    CONSTRAINT FK_FACT_MARKETING_CUSTOMER FOREIGN KEY (customer_sk) REFERENCES DIM_CUSTOMER(customer_sk),
    CONSTRAINT FK_FACT_MARKETING_REGION   FOREIGN KEY (region_sk)   REFERENCES DIM_REGION(region_sk),
    CONSTRAINT FK_FACT_MARKETING_DATE     FOREIGN KEY (event_date_sk) REFERENCES DIM_DATE(date_sk)
);

-- ─────────────────────────────────────────────────────────────
-- AUDIT / LINEAGE: pipeline_run_log
-- ─────────────────────────────────────────────────────────────
CREATE TABLE pipeline_run_log (
    run_id              BIGINT          NOT NULL IDENTITY(1,1),
    pipeline_name       VARCHAR(100)    NOT NULL,
    source_system       VARCHAR(50)     NOT NULL,
    target_table        VARCHAR(100)    NOT NULL,
    run_date            DATE            NOT NULL,
    status              VARCHAR(20)     NOT NULL,   -- RUNNING | SUCCESS | FAILED
    rows_extracted      BIGINT              NULL,
    rows_loaded         BIGINT              NULL,
    rows_rejected       BIGINT              NULL,
    start_time          DATETIME2(3)    NOT NULL,
    end_time            DATETIME2(3)        NULL,
    error_message       NVARCHAR(MAX)       NULL,
    CONSTRAINT PK_pipeline_run_log PRIMARY KEY (run_id)
);
