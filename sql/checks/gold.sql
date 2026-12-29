-- =====================================================================
-- GOLD CHECKS
-- Conservation and known defects. Deliberately no volume checks: Gold is
-- views over Silver, they cannot go stale, and a row count moving is
-- business reality rather than a pipeline fault.
-- Baselines measured on the 43-load-day Bronze, activity window
-- 2026-09-18 to 2026-12-29.
-- =====================================================================

USE ROLE ACCOUNTADMIN;
USE DATABASE SALES_ANALYTICS;
USE SCHEMA GOLD;
USE WAREHOUSE SALES_WH;

-- 1. ATTRIBUTION INTEGRITY. MIN_LAG must be >= 0 and ATTRIBUTED_CALLS
--    must equal DISTINCT_CALLS. A negative lag means a call was credited
--    to a dial that happened after it, which is how the first cohort
--    attempt failed. Baseline: 0 / 86 / 3,617 / 3,617.
SELECT MIN(DATEDIFF('day', DIAL_DATE, ACTIVITY_LOG_DATE)) AS MIN_LAG,
       MAX(DATEDIFF('day', DIAL_DATE, ACTIVITY_LOG_DATE)) AS MAX_LAG,
       COUNT(*)                                           AS ATTRIBUTED_CALLS,
       COUNT(DISTINCT SC_ROW_KEY)                         AS DISTINCT_CALLS
FROM OUTBOUND_SC_ATTRIBUTED;

-- 2. CONSERVATION: the closer report against its source view.
--    GAP must equal NULL_SC_DATE, and in practice both are zero.
--    DATE_OF_STRATEGY_CALL is a COALESCE onto ACTIVITY_AT, so it is
--    effectively never null and the report's WHERE clause filters
--    nothing. Any gap therefore means a join is dropping rows.
--    This check found exactly that: 8 calls with a null CLOSER_NAME
--    failed to rejoin the spine, because NULL = NULL is unknown.
--    Fixed with EQUAL_NULL in build/gold.sql. Baseline now 0 / 0.
WITH src AS (
  SELECT COUNT(*) AS strategy_calls,
         SUM(IFF(DATE_OF_STRATEGY_CALL IS NULL, 1, 0)) AS null_sc_date
  FROM ALL_STRATEGIES_DETAILS
),
rpt AS (
  SELECT SUM(CALL_BOOKED) AS call_booked FROM RPT_CLOSER
)
SELECT src.strategy_calls          AS SOURCE_CALLS,
       rpt.call_booked             AS REPORT_CALLS,
       src.strategy_calls - rpt.call_booked AS GAP,
       src.null_sc_date            AS NULL_SC_DATE
FROM src, rpt;

-- 2b. CONSERVATION: the setter reports against their source views.
--     Same failure mode as check 2, on the setter name rather than the
--     closer name. Nothing would have caught this before, which is why
--     it is here. Both gaps must be zero.
SELECT 'outbound' AS REPORT,
       (SELECT COUNT(*) FROM OUTBOUND_STRATEGIES_BOOKED)           AS SOURCE_ROWS,
       (SELECT SUM(total_outbound_calls) FROM RPT_OUTBOUND_SETTER) AS REPORT_ROWS,
       (SELECT COUNT(*) FROM OUTBOUND_STRATEGIES_BOOKED)
         - (SELECT SUM(total_outbound_calls) FROM RPT_OUTBOUND_SETTER) AS GAP
UNION ALL
SELECT 'inbound',
       (SELECT COUNT(*) FROM INBOUND_STRATEGIES_BOOKED),
       (SELECT SUM(inbound_booked) FROM RPT_INBOUND_SETTER),
       (SELECT COUNT(*) FROM INBOUND_STRATEGIES_BOOKED)
         - (SELECT SUM(inbound_booked) FROM RPT_INBOUND_SETTER);

-- 3. KNOWN DEFECT: set_to_show_rate above 1.0.
--    ALL_STRATEGIES_DETAILS runs more than one row per lead, so a setter
--    can show more calls than they set on a given day. Track the rate,
--    not the raw count: it falls as volume rises because these are
--    small-number artifacts. Baseline at 31 load days: 11 of 797
--    cells, 1.38%, max 2.0. Re-measure after the EQUAL_NULL fix.
SELECT COUNT(*)                              AS CELLS_WITH_SETS,
       SUM(IFF(set_to_show_rate > 1, 1, 0))  AS CELLS_OVER_ONE,
       ROUND(100.0 * SUM(IFF(set_to_show_rate > 1, 1, 0)) / NULLIF(COUNT(*),0), 2)
                                             AS PCT_OVER_ONE,
       MAX(set_to_show_rate)                 AS MAX_SET_TO_SHOW,
       SUM(outbound_set)                     AS TOTAL_SETS,
       SUM(total_closer_show)                AS TOTAL_SHOWS
FROM RPT_OUTBOUND_SETTER
WHERE outbound_set > 0;

-- 4. GRAIN. The cause of check 3. Baseline around 1.5 rows per lead.
SELECT COUNT(*)                AS STRATEGY_CALL_ROWS,
       COUNT(DISTINCT LEAD_ID) AS DISTINCT_LEADS,
       ROUND(COUNT(*) / NULLIF(COUNT(DISTINCT LEAD_ID), 0), 2) AS ROWS_PER_LEAD
FROM ALL_STRATEGIES_DETAILS;

-- 5. TRACEABILITY. Not a pass/fail: a structural property of the source.
--    Roughly two strategy calls in five have no booking dial or triage to
--    trace back to, and more history barely moves it (46.5% at 60 days,
--    42.8% at 91). Open question for Avirup, not a pipeline defect.
--    Baseline: 6,381 calls, 3,617 traced to an outbound dial. Watch
--    PCT_UNTRACED rather than the count; it sat near 43%.
WITH keyed AS (
  SELECT ROW_NUMBER() OVER (ORDER BY LEAD_ID, ACTIVITY_LOG_DATE) AS SC_ROW_KEY, LEAD_ID
  FROM ALL_STRATEGIES_DETAILS
)
SELECT COUNT(*)            AS STRATEGY_CALLS,
       COUNT(o.SC_ROW_KEY) AS TRACED_TO_OUTBOUND_DIAL,
       COUNT(i.SC_ROW_KEY) AS TRACED_TO_TRIAGE,
       SUM(IFF(o.SC_ROW_KEY IS NULL AND i.SC_ROW_KEY IS NULL, 1, 0)) AS UNTRACED,
       ROUND(100.0 * SUM(IFF(o.SC_ROW_KEY IS NULL AND i.SC_ROW_KEY IS NULL, 1, 0))
             / NULLIF(COUNT(*),0), 1) AS PCT_UNTRACED
FROM keyed k
LEFT JOIN OUTBOUND_SC_ATTRIBUTED o ON o.SC_ROW_KEY = k.SC_ROW_KEY
LEFT JOIN INBOUND_SC_ATTRIBUTED  i ON i.SC_ROW_KEY = k.SC_ROW_KEY;

-- 6. NON-EMPTY REPORTS. Each report must have rows whenever its primary
--    source view does. Zero rows against zero source is correct; zero
--    rows against a populated source is a broken join or filter.
SELECT 'RPT_OUTBOUND_SETTER' AS RPT,
       (SELECT COUNT(*) FROM OUTBOUND_STRATEGIES_BOOKED) AS SOURCE_ROWS,
       (SELECT COUNT(*) FROM RPT_OUTBOUND_SETTER)        AS REPORT_ROWS
UNION ALL
SELECT 'RPT_INBOUND_SETTER',
       (SELECT COUNT(*) FROM INBOUND_STRATEGIES_BOOKED),
       (SELECT COUNT(*) FROM RPT_INBOUND_SETTER)
UNION ALL
SELECT 'RPT_CLOSER',
       (SELECT COUNT(*) FROM ALL_STRATEGIES_DETAILS),
       (SELECT COUNT(*) FROM RPT_CLOSER)
UNION ALL
SELECT 'RPT_OBJECTIONS_FACED',
       (SELECT COUNT(*) FROM SILVER.CUSTOM_ACTIVITIES_ALL_LEADS_DETAILS),
       (SELECT COUNT(*) FROM RPT_OBJECTIONS_FACED);

-- 7. REPORT TOTALS, for the run log rather than as an assertion.
SELECT 'outbound' AS REPORT, COUNT(*) AS ROWS_, COUNT(DISTINCT setter) AS SETTERS,
       SUM(total_outbound_calls) AS CALLS, SUM(outbound_set) AS SETS,
       SUM(total_closer_show) AS SHOWS, SUM(total_sale) AS SALES,
       SUM(total_revenue) AS REVENUE
FROM RPT_OUTBOUND_SETTER
UNION ALL
SELECT 'inbound', COUNT(*), COUNT(DISTINCT setter),
       SUM(inbound_booked), SUM(strategy_call_booked),
       SUM(strategy_call_taken), SUM(total_sales), NULL
FROM RPT_INBOUND_SETTER;

-- 8. OBJECTIONS DENOMINATOR.
--    TOTAL_CALLS must equal the mixed plus real-objection-only groups.
--    If it matches the all-calls figure instead, the no-show filter in
--    RPT_OBJECTIONS_FACED has been lost. Baseline: 1,809 evaluated,
--    3,589 no-show-only excluded.
WITH kinds AS (
  SELECT CASE
           WHEN ARRAY_SIZE(objections) = 1
            AND objections[0]::STRING = 'No Show'              THEN 'a_no_show_only'
           WHEN ARRAY_CONTAINS('No Show'::VARIANT, objections) THEN 'b_mixed'
           ELSE                                                     'c_real_only'
         END AS kind,
         COUNT(*) AS activities
  FROM (
    SELECT GET(WRAPPED_ACTIVITIES,
               'custom.cf_aIN5Gtqq33tUCCBxFTW63FY6d3mofnKIfFqfWPkvNla') AS objections
    FROM SILVER.CUSTOM_ACTIVITIES_ALL_LEADS_DETAILS
    WHERE GET(WRAPPED_ACTIVITIES,
              'custom.cf_aIN5Gtqq33tUCCBxFTW63FY6d3mofnKIfFqfWPkvNla') IS NOT NULL
  )
  GROUP BY 1
)
SELECT SUM(IFF(kind = 'a_no_show_only', activities, 0)) AS NO_SHOW_ONLY,
       SUM(IFF(kind <> 'a_no_show_only', activities, 0)) AS EVALUATED_EXPECTED,
       (SELECT SUM(total_calls) FROM RPT_OBJECTIONS_FACED) AS REPORT_TOTAL_CALLS
FROM kinds;
