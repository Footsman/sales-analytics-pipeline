-- =====================================================================
-- BRONZE CHECKS
-- Each compares the pipeline against itself, never against expected
-- business volume. A quiet day is not a defect.
-- =====================================================================

USE ROLE ACCOUNTADMIN;
USE DATABASE SALES_ANALYTICS;
USE SCHEMA BRONZE;
USE WAREHOUSE SALES_WH;

-- 1. LOAD FAILURES.  Must return zero rows.
--    Replaces VALIDATE(), which Snowflake does not support on a COPY
--    that carries a transform, and all four of ours do.
SELECT 'LEAD_ACTIVITIES_RAW' AS TBL, FILE_NAME, STATUS,
       ROW_PARSED, ROW_COUNT, ERROR_COUNT, FIRST_ERROR_MESSAGE
FROM TABLE(INFORMATION_SCHEMA.COPY_HISTORY(
       TABLE_NAME => 'SALES_ANALYTICS.BRONZE.LEAD_ACTIVITIES_RAW',
       START_TIME => DATEADD(hour, -6, CURRENT_TIMESTAMP())))
WHERE ERROR_COUNT > 0 OR STATUS <> 'Loaded'
UNION ALL
SELECT 'CUSTOM_ACTIVITIES_RAW', FILE_NAME, STATUS,
       ROW_PARSED, ROW_COUNT, ERROR_COUNT, FIRST_ERROR_MESSAGE
FROM TABLE(INFORMATION_SCHEMA.COPY_HISTORY(
       TABLE_NAME => 'SALES_ANALYTICS.BRONZE.CUSTOM_ACTIVITIES_RAW',
       START_TIME => DATEADD(hour, -6, CURRENT_TIMESTAMP())))
WHERE ERROR_COUNT > 0 OR STATUS <> 'Loaded'
UNION ALL
SELECT 'CLOSE_CRM_USERS_RAW', FILE_NAME, STATUS,
       ROW_PARSED, ROW_COUNT, ERROR_COUNT, FIRST_ERROR_MESSAGE
FROM TABLE(INFORMATION_SCHEMA.COPY_HISTORY(
       TABLE_NAME => 'SALES_ANALYTICS.BRONZE.CLOSE_CRM_USERS_RAW',
       START_TIME => DATEADD(hour, -6, CURRENT_TIMESTAMP())))
WHERE ERROR_COUNT > 0 OR STATUS <> 'Loaded'
UNION ALL
SELECT 'LEADS_RAW', FILE_NAME, STATUS,
       ROW_PARSED, ROW_COUNT, ERROR_COUNT, FIRST_ERROR_MESSAGE
FROM TABLE(INFORMATION_SCHEMA.COPY_HISTORY(
       TABLE_NAME => 'SALES_ANALYTICS.BRONZE.LEADS_RAW',
       START_TIME => DATEADD(hour, -6, CURRENT_TIMESTAMP())))
WHERE ERROR_COUNT > 0 OR STATUS <> 'Loaded'
ORDER BY TBL, FILE_NAME;

-- 2. WHAT LANDED, per table.
SELECT 'LEAD_ACTIVITIES_RAW' AS TBL, COUNT(*) AS ROWS_,
       COUNT(DISTINCT INSERT_DATE::DATE) AS LOAD_DAYS,
       MIN(INSERT_DATE::DATE) AS FIRST_DAY, MAX(INSERT_DATE::DATE) AS LAST_DAY
FROM LEAD_ACTIVITIES_RAW
UNION ALL SELECT 'CUSTOM_ACTIVITIES_RAW', COUNT(*), COUNT(DISTINCT INSERT_DATE::DATE),
       MIN(INSERT_DATE::DATE), MAX(INSERT_DATE::DATE) FROM CUSTOM_ACTIVITIES_RAW
UNION ALL SELECT 'CLOSE_CRM_USERS_RAW', COUNT(*), COUNT(DISTINCT INSERT_DATE::DATE),
       MIN(INSERT_DATE::DATE), MAX(INSERT_DATE::DATE) FROM CLOSE_CRM_USERS_RAW
UNION ALL SELECT 'LEADS_RAW', COUNT(*), COUNT(DISTINCT INSERT_DATE::DATE),
       MIN(INSERT_DATE::DATE), MAX(INSERT_DATE::DATE) FROM LEADS_RAW
ORDER BY TBL;

-- 3. MERGE-KEY SAFETY.
--    distinct_activity_lead_pairs must be >= distinct_activities.
--    The gap is the lead-merge population: activities that moved between
--    leads. Measured at 346 of 711,279 on 31 load days.
WITH acts AS (
  SELECT f.value:id::STRING      AS ACTIVITY_ID,
         f.value:lead_id::STRING AS LEAD_ID
  FROM LEAD_ACTIVITIES_RAW r,
       LATERAL FLATTEN(input => r.JSON_OBJECT:data) f
)
SELECT COUNT(*)                                      AS FLATTENED_ROWS,
       COUNT(DISTINCT ACTIVITY_ID)                   AS DISTINCT_ACTIVITIES,
       COUNT(DISTINCT ACTIVITY_ID || '|' || LEAD_ID) AS DISTINCT_ACTIVITY_LEAD_PAIRS,
       SUM(IFF(ACTIVITY_ID IS NULL, 1, 0))           AS NULL_ACTIVITY_ID,
       SUM(IFF(LEAD_ID IS NULL, 1, 0))               AS NULL_LEAD_ID
FROM acts;

-- 4. SOURCE PRUNING WINDOW.
--    window_days reads 60 on every load day, and earliest_activity advances
--    exactly one day per load day. If window_days changes, the source's
--    retention policy changed and the backfill assumptions need revisiting.
SELECT r.INSERT_DATE::DATE                           AS LOAD_DAY,
       COUNT(*)                                      AS ACTIVITIES,
       MIN(f.value:activity_at::TIMESTAMP_NTZ)::DATE AS EARLIEST_ACTIVITY,
       MAX(f.value:activity_at::TIMESTAMP_NTZ)::DATE AS LATEST_ACTIVITY,
       DATEDIFF('day',
                MIN(f.value:activity_at::TIMESTAMP_NTZ),
                MAX(f.value:activity_at::TIMESTAMP_NTZ)) AS WINDOW_DAYS
FROM LEAD_ACTIVITIES_RAW r,
     LATERAL FLATTEN(input => r.JSON_OBJECT:data) f
GROUP BY 1
ORDER BY 1;
