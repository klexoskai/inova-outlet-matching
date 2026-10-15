-- -----------------------------------------------------------------------------
-- SELECT Distributor data for HK, dedupe and select relevant cols

SELECT * FROM DEV_IN_DATA_MART.STAR_SCHEMA.DIM_DISTRIBUTOR_CUSTOMER_SHIP_TO_DETAILS

select * from 
prod_data_mart.star_schema.fact_distributor_sales
where distributor_country_code = 'HK' LIMIT 100
-- WHERE ship_to_code in ('70149854', '701449855')

SELECT DISTINCT
    SHIP_TO_CODE,
    CUSTOMER_NAME,
FROM prod_data_mart.star_schema.fact_distributor_sales
WHERE distributor_country_code = 'HK'
  AND SHIP_TO_CODE IS NOT NULL; -- 2695 rows 

SELECT DISTINCT
    SHIP_TO_CODE,
FROM PROD_BASE.ZUELLIG.HK_SALES
  WHERE SHIP_TO_CODE IS NOT NULL; -- 5508rows for code x name x addy // 3991 distinct rows for code only

"SHIP_TO_NAME",
    "SHIP_TO_ADDRESS_1",
    "SHIP_TO_ADDRESS_2",
    "SHIP_TO_ADDRESS_3"

-- -----------------------------------------------------------------------------
-- STEP 2: doing the matching to enrich with address info

WITH fact_hk AS (
    SELECT DISTINCT SHIP_TO_CODE
    FROM prod_data_mart.star_schema.fact_distributor_sales
    WHERE distributor_country_code = 'HK'
      AND SHIP_TO_CODE IS NOT NULL
),

zuellig_lookup AS (
    SELECT
        "SHIP TO CODE",
        "SHIP TO NAME",
        "SHIP TO ADDRESS 1",
        "SHIP TO ADDRESS 2",
        "SHIP TO ADDRESS 3"
    FROM PROD_RAW.ZUELLIG.HK_SALES_ZUELLIG
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY "SHIP TO CODE"
        ORDER BY "SHIP TO NAME", "SHIP TO ADDRESS 1", "SHIP TO ADDRESS 2", "SHIP TO ADDRESS 3"
    ) = 1
)

-- Enriched: fact codes + Zuellig name/address
SELECT
    f.SHIP_TO_CODE,
    z."SHIP TO NAME",
    z."SHIP TO ADDRESS 1",
    z."SHIP TO ADDRESS 2",
    z."SHIP TO ADDRESS 3",
    z."SHIP TO CODE" IS NOT NULL AS ZUELLIG_MATCHED
FROM fact_hk f
LEFT JOIN zuellig_lookup z
    ON TRIM(f.SHIP_TO_CODE) = TRIM(z."SHIP TO CODE")
ORDER BY f.SHIP_TO_CODE;

-------------------------------------------------------------------------------------------
-- STEP 3: doing the matching to enrich with address info

-- Kimmy's file has 4313
-- what are we going to set as master ID (same name/ address == same master ID)


-------------------------------------------------------------------------------------------

USE DATABASE DEV_IN_BASE;
USE SCHEMA OUTLET_MATCHING;

-- -----------------------------------------------------------------------------
-- 1. Ensure NORMALIZE_OUTLET_TEXT + master vectors (idempotent)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION NORMALIZE_OUTLET_TEXT(TEXT_IN STRING)
RETURNS STRING
AS
$$
  CASE
    WHEN TEXT_IN IS NULL THEN ''
    WHEN LOWER(TRIM(TEXT_IN)) IN (
      '', 'none', 'nan', 'n/a', 'nil', 'null', 'not available',
      'tidak ada', 'tidak tersedia', '-', '--', '.', 'no info', 'not informed'
    ) THEN ''
    ELSE REGEXP_REPLACE(TRIM(TEXT_IN), '\\s+', ' ')
  END
$$;

ALTER TABLE MASTER_INOVA_HK_MOCK2 ADD COLUMN IF NOT EXISTS NAME_VEC VECTOR(FLOAT, 768);
ALTER TABLE MASTER_INOVA_HK_MOCK2 ADD COLUMN IF NOT EXISTS ADDR_VEC VECTOR(FLOAT, 768);

UPDATE MASTER_INOVA_HK_MOCK2
SET NAME_VEC = AI_EMBED('snowflake-arctic-embed-m-v1.5', NORMALIZE_OUTLET_TEXT(MASTER_OUTLET_NAME))
WHERE NAME_VEC IS NULL
  AND NORMALIZE_OUTLET_TEXT(MASTER_OUTLET_NAME) <> '';

UPDATE MASTER_INOVA_HK_MOCK2
SET ADDR_VEC = AI_EMBED(
    'snowflake-arctic-embed-m-v1.5',
    NORMALIZE_OUTLET_TEXT(SHIP_TO_FULL_ADDRESS)
)
WHERE ADDR_VEC IS NULL
  AND NORMALIZE_OUTLET_TEXT(SHIP_TO_FULL_ADDRESS) <> '';

-- -----------------------------------------------------------------------------
-- 2. Score: best master match per distinct sales outlet
-- -----------------------------------------------------------------------------
CREATE OR REPLACE TABLE HK_SALES_ZUELLIG_MASTER_MATCH_WEIGHTED AS
WITH sales AS (
    SELECT
        "SHIP TO CODE",
        "SHIP TO NAME",
        "SHIP TO ADDRESS 1",
        "SHIP TO ADDRESS 2",
        "SHIP TO ADDRESS 3",
        NAME_VEC,
        ADDR_VEC
    FROM HK_SALES_ZUELLIG
    WHERE ADDR_VEC IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY "SHIP TO CODE"
        ORDER BY "SHIP TO NAME", "SHIP TO ADDRESS 1", "SHIP TO ADDRESS 2", "SHIP TO ADDRESS 3"
    ) = 1
),
scored AS (
    SELECT
        s."SHIP TO CODE"                                  AS SALES_SHIP_TO_CODE,
        s."SHIP TO NAME"                                   AS SALES_SHIP_TO_NAME,
        TRIM(CONCAT_WS(' ',
          NORMALIZE_OUTLET_TEXT(s."SHIP TO ADDRESS 1"),
          NORMALIZE_OUTLET_TEXT(s."SHIP TO ADDRESS 2"),
          NORMALIZE_OUTLET_TEXT(s."SHIP TO ADDRESS 3")))  AS SALES_ship_to_full_address,
        m.MASTER_INOVA_ID                                  AS MASTER_INOVA_ID,
        m.MASTER_OUTLET_NAME                               AS MASTER_SHIP_TO_NAME,
        NORMALIZE_OUTLET_TEXT(m.SHIP_TO_FULL_ADDRESS)      AS MASTER_ship_to_full_address,
        VECTOR_COSINE_SIMILARITY(s.NAME_VEC, m.NAME_VEC) * 100.0 AS MATCH_name_pct,
        VECTOR_COSINE_SIMILARITY(s.ADDR_VEC, m.ADDR_VEC) * 100.0 AS MATCH_address_pct,
        CASE
            WHEN NORMALIZE_OUTLET_TEXT(s."SHIP TO NAME") <> '' AND s.NAME_VEC IS NOT NULL
                THEN (0.5 * VECTOR_COSINE_SIMILARITY(s.NAME_VEC, m.NAME_VEC)
                      + 0.5 * VECTOR_COSINE_SIMILARITY(s.ADDR_VEC, m.ADDR_VEC)) * 100.0
            ELSE VECTOR_COSINE_SIMILARITY(s.ADDR_VEC, m.ADDR_VEC) * 100.0
        END AS MATCH_weighted_pct,
        ROW_NUMBER() OVER (
            PARTITION BY s."SHIP TO CODE"
            ORDER BY
              CASE
                  WHEN NORMALIZE_OUTLET_TEXT(s."SHIP TO NAME") <> '' AND s.NAME_VEC IS NOT NULL
                      THEN (0.5 * VECTOR_COSINE_SIMILARITY(s.NAME_VEC, m.NAME_VEC)
                            + 0.5 * VECTOR_COSINE_SIMILARITY(s.ADDR_VEC, m.ADDR_VEC))
                  ELSE VECTOR_COSINE_SIMILARITY(s.ADDR_VEC, m.ADDR_VEC)
              END DESC
        ) AS RANK
    FROM sales s
    CROSS JOIN MASTER_INOVA_HK_MOCK2 m
    WHERE m.ADDR_VEC IS NOT NULL
)
SELECT
    SALES_SHIP_TO_CODE,
    SALES_SHIP_TO_NAME,
    SALES_ship_to_full_address,
    MASTER_INOVA_ID,
    MASTER_SHIP_TO_NAME,
    MASTER_ship_to_full_address,
    MATCH_name_pct,
    MATCH_address_pct,
    MATCH_weighted_pct,
    CASE
        WHEN MATCH_weighted_pct >= 85 THEN 'strong'
        WHEN MATCH_weighted_pct >= 71 THEN 'average'
        ELSE 'poor'
    END AS MATCH_TIER,
    CASE
        WHEN MATCH_weighted_pct >= 85 THEN 'auto_match'
        WHEN MATCH_weighted_pct >= 71 THEN 'review_queue'
        ELSE 'manual_required'
    END AS DECISION
FROM scored
WHERE RANK = 1
ORDER BY SALES_SHIP_TO_CODE;