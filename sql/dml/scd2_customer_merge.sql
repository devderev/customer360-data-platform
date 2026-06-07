-- ============================================================
-- SCD Type 2 MERGE — DIM_CUSTOMER
-- Handles: inserts, updates (expire old + insert new), no-ops
-- Source: STG_CUSTOMER (staging table fed by ETL)
-- ============================================================

-- Step 1: Expire rows where tracked attributes have changed
UPDATE tgt
SET    tgt.valid_to   = SYSUTCDATETIME(),
       tgt.is_current = 0,
       tgt.updated_at = SYSUTCDATETIME()
FROM   DIM_CUSTOMER tgt
INNER JOIN STG_CUSTOMER stg
       ON  tgt.customer_nk  = stg.customer_nk
       AND tgt.source_system = stg.source_system
       AND tgt.is_current    = 1
       AND tgt.row_hash     <> stg.row_hash;   -- attribute has changed

-- Step 2: Insert new rows (new customers + changed versions)
INSERT INTO DIM_CUSTOMER (
    customer_nk,
    source_system,
    first_name,
    last_name,
    email,
    phone,
    address_line1,
    city,
    country_code,
    region_sk,
    customer_segment,
    account_manager,
    valid_from,
    valid_to,
    is_current,
    row_hash
)
SELECT
    stg.customer_nk,
    stg.source_system,
    stg.first_name,
    stg.last_name,
    stg.email,
    stg.phone,
    stg.address_line1,
    stg.city,
    stg.country_code,
    r.region_sk,
    stg.customer_segment,
    stg.account_manager,
    SYSUTCDATETIME()        AS valid_from,
    '9999-12-31'            AS valid_to,
    1                       AS is_current,
    stg.row_hash
FROM  STG_CUSTOMER stg
LEFT JOIN DIM_REGION r
       ON r.country_code = stg.country_code
WHERE NOT EXISTS (
    -- not already current with same hash
    SELECT 1
    FROM   DIM_CUSTOMER tgt
    WHERE  tgt.customer_nk  = stg.customer_nk
    AND    tgt.source_system = stg.source_system
    AND    tgt.is_current    = 1
    AND    tgt.row_hash      = stg.row_hash
);

-- ─────────────────────────────────────────────────────────────
-- Staging table definition (loaded by ETL before merge)
-- ─────────────────────────────────────────────────────────────
/*
CREATE TABLE STG_CUSTOMER (
    customer_nk         VARCHAR(50)     NOT NULL,
    source_system       VARCHAR(20)     NOT NULL,
    first_name          NVARCHAR(100)   NOT NULL,
    last_name           NVARCHAR(100)   NOT NULL,
    email               VARCHAR(254)    NOT NULL,
    phone               VARCHAR(30)         NULL,
    address_line1       NVARCHAR(200)       NULL,
    city                NVARCHAR(100)       NULL,
    country_code        CHAR(2)             NULL,
    customer_segment    VARCHAR(30)         NULL,
    account_manager     NVARCHAR(100)       NULL,
    row_hash            CHAR(64)        NOT NULL,   -- computed by ETL (SHA-256)
    batch_id            BIGINT          NOT NULL
);
*/
