-- =====================================================================
-- SILVER CHECKS
-- Each has a right answer derived from the pipeline itself. None is keyed
-- to expected volume. Baselines in the comments were measured on the
-- 43-load-day Bronze, activity window 2026-09-18 to 2026-12-29.
-- =====================================================================

USE ROLE ACCOUNTADMIN;
USE DATABASE SALES_ANALYTICS;
USE SCHEMA SILVER;
USE WAREHOUSE SALES_WH;

-- 1. FLATTEN CONSERVATION.
--    TARGET_ROWS must equal the distinct (lead, activity) pairs in the
--    transient, and must exceed DISTINCT_ACTIVITIES by the lead-merge
--    count. Equal values mean the two-column merge key stopped working.
--    Baseline: 894,499 rows / 894,080 activities / gap 419.
SELECT COUNT(*)                    AS TARGET_ROWS,
       COUNT(DISTINCT ACTIVITY_ID) AS DISTINCT_ACTIVITIES,
       COUNT(*) - COUNT(DISTINCT ACTIVITY_ID) AS LEAD_MERGE_GAP,
       COUNT(DISTINCT LEAD_ID)     AS DISTINCT_LEADS,
       MIN(ACTIVITY_AT)            AS EARLIEST,
       MAX(ACTIVITY_AT)            AS LATEST
FROM LEAD_ACTIVITIES_PROCESSED;

-- 2. NULL ACTIVITY ID. Must be zero: a null means the flatten broke.
SELECT SUM(IFF(ACTIVITY_ID IS NULL, 1, 0)) AS NULL_ACTIVITY_ID
FROM LEAD_ACTIVITIES_PROCESSED;

-- 3. UNMATCHED USER IDS. Must be zero.
--    Close retains records for departed staff, so every user id appearing
--    in activity data resolves, even in the oldest part of the window.
--    A non-zero value means the users extraction broke.
--    Baseline: 0 missing, 0 distinct missing.
SELECT COUNT(*)                                                    AS ACTIVITIES,
       COUNT(a.USER_ID)                                            AS WITH_USER_ID,
       SUM(IFF(a.USER_ID IS NOT NULL AND u.USER_ID IS NULL, 1, 0)) AS MISSING_FROM_ROSTER,
       COUNT(DISTINCT CASE WHEN a.USER_ID IS NOT NULL AND u.USER_ID IS NULL
                           THEN a.USER_ID END)                     AS DISTINCT_MISSING_IDS
FROM LEAD_ACTIVITIES_PROCESSED a
LEFT JOIN CLOSE_CRM_USERS_PROCESSED u ON u.USER_ID = a.USER_ID;

-- 4. UNRESOLVED DICTIONARY FIELDS. MISSING_FROM_DICTIONARY must be zero.
--    This is the check that catches the alphabetical-key-ordering
--    assumption in the regex extraction failing.
--    Baseline: 0 missing. The count of fields in use grows as the
--    window lengthens; only the zero matters.
WITH used AS (
  SELECT DISTINCT REPLACE(kv.key, 'custom.', '') AS field_id
  FROM CUSTOM_ACTIVITIES_ALL_LEADS_DETAILS det,
       LATERAL FLATTEN(input => det.WRAPPED_ACTIVITIES) kv
),
defined AS (
  SELECT DISTINCT CUSTOM_ACTIVITY_OUTCOME_ID AS field_id FROM CUSTOM_ACTIVITIES
)
SELECT COUNT(*)                                 AS FIELDS_USED_IN_DATA,
       SUM(IFF(defined.field_id IS NULL, 1, 0)) AS MISSING_FROM_DICTIONARY
FROM used
LEFT JOIN defined ON defined.field_id = used.field_id;

-- 5. ORPHAN CUSTOM ACTIVITIES.
--    Activities typed CustomActivity carrying no custom.* keys at all.
--    Not a defect, but the count must match UNRESOLVED_ACTIVITY_TYPE in
--    check 6 exactly. Baseline: 2.
SELECT COUNT(*) AS ORPHAN_CUSTOM_ACTIVITIES
FROM LEAD_ACTIVITIES_PROCESSED act
LEFT JOIN CUSTOM_ACTIVITIES_ALL_LEADS_DETAILS det ON det.ACTIVITY_ID = act.ACTIVITY_ID
WHERE act.TYPE = 'CustomActivity'
  AND det.ACTIVITY_ID IS NULL;

-- 6. SUMMARY RESOLUTION.
--    UNRESOLVED_USER must be zero. UNRESOLVED_ACTIVITY_TYPE must equal
--    the orphan count above; anything larger means a stale input table.
--    Baseline: 1,055,061 rows / 2 unresolved types / 0 unresolved users.
SELECT COUNT(*)                                                                  AS SUMMARY_ROWS,
       SUM(IFF(CUSTOM_ACTIVITY_ID IS NOT NULL AND CUSTOM_ACTIVITY IS NULL, 1, 0)) AS UNRESOLVED_ACTIVITY_TYPE,
       SUM(IFF(USER_ID IS NOT NULL AND DEA_INTERNAL_NAME IS NULL, 1, 0))          AS UNRESOLVED_USER,
       MIN(ACTIVITY_AT)                                                          AS EARLIEST,
       MAX(ACTIVITY_AT)                                                          AS LATEST
FROM LEADS_ACTIVITIES_SUMMARY;

-- 7. STALENESS SWEEP across the whole chain.
--    Every table must reflect the same Bronze load. A table frozen at a
--    previous run's figure is the failure mode that cost us an afternoon:
--    the summary looked healthy while two inputs were a month old.
SELECT 'LEAD_ACTIVITIES_PROCESSED'           AS TBL, COUNT(*) AS ROW_CT
FROM LEAD_ACTIVITIES_PROCESSED
UNION ALL SELECT 'LEAD_ACTIVITIES_EMAIL',               COUNT(*) FROM LEAD_ACTIVITIES_EMAIL
UNION ALL SELECT 'CUSTOM_ACTIVITIES_ALL_LEADS_DETAILS', COUNT(*) FROM CUSTOM_ACTIVITIES_ALL_LEADS_DETAILS
UNION ALL SELECT 'CUSTOM_ACTIVITIES',                   COUNT(*) FROM CUSTOM_ACTIVITIES
UNION ALL SELECT 'CLOSE_CRM_USERS_PROCESSED',           COUNT(*) FROM CLOSE_CRM_USERS_PROCESSED
UNION ALL SELECT 'LEADS_ACTIVITIES_SUMMARY',            COUNT(*) FROM LEADS_ACTIVITIES_SUMMARY
ORDER BY TBL;

-- 8. NON-FAILING ALERT: field names bound to more than one id.
--    Reports the collisions that make joining on name unsafe. Expected,
--    not an error. Closer has four ids, Notes five.
SELECT CUSTOM_ACTIVITY_OUTCOME_NAME,
       COUNT(DISTINCT CUSTOM_ACTIVITY_OUTCOME_ID) AS FIELD_IDS
FROM CUSTOM_ACTIVITIES
GROUP BY 1
HAVING COUNT(DISTINCT CUSTOM_ACTIVITY_OUTCOME_ID) > 1
ORDER BY FIELD_IDS DESC, 1;

-- 9. NON-FAILING ALERT: dictionary size.
--    A drop to zero or near-zero is a hard failure. Any other change is
--    news, not an outage: it means the source added or retired a field.
--    Baseline: 29 activity types, 138 distinct fields, 235 pairs.
--    Fields are shared across activity types, which is why the
--    objections field appears on both Strategy Call and SC Follow Up.
--    The 235 carried through the profiling notes is the pair count,
--    not a field count.
SELECT COUNT(DISTINCT CUSTOM_ACTIVITY_ID)         AS ACTIVITY_TYPES,
       COUNT(DISTINCT CUSTOM_ACTIVITY_OUTCOME_ID) AS FIELD_DEFINITIONS,
       COUNT(*)                                   AS PAIRS
FROM CUSTOM_ACTIVITIES;
