-- =====================================================================
-- VALIDATE
-- Runs between the Gold build and the export. Records eleven measurements
-- every run, and raises on the seven that have a right answer.
--
-- Metrics are written BEFORE the raise, deliberately. A failing run is
-- exactly when you most want to know what the numbers were, and a task
-- that aborts before recording leaves nothing behind to look at.
--
-- A Snowflake Task stores no query output, so a bare SELECT in a task
-- body goes nowhere. Everything worth keeping goes into RUN_METRICS.
-- =====================================================================

USE ROLE ACCOUNTADMIN;
USE DATABASE SALES_ANALYTICS;
USE SCHEMA GOLD;
USE WAREHOUSE SALES_WH;

CREATE TABLE IF NOT EXISTS RUN_METRICS (
  RUN_AT   TIMESTAMP_NTZ,
  METRIC   STRING,
  VALUE    NUMBER(38,4),
  SEVERITY STRING,   -- 'halt' or 'report'
  BREACHED BOOLEAN   -- true only where a halt condition was met
);

CREATE OR REPLACE PROCEDURE SP_VALIDATE()
RETURNS STRING
LANGUAGE SQL
AS
$$
DECLARE
  validation_failed EXCEPTION (-20001,
    'Pipeline validation failed. Query GOLD.RUN_METRICS WHERE BREACHED for the detail.');
  breaches INTEGER;
BEGIN

  LET run_ts TIMESTAMP_NTZ := CURRENT_TIMESTAMP();

  -- ---------------- halting measurements ----------------

  -- 1. Files that errored or did not load, across all four Bronze tables.
  LET bronze_errors INTEGER := (
    SELECT COUNT(*) FROM (
      SELECT 1 AS n FROM TABLE(SALES_ANALYTICS.INFORMATION_SCHEMA.COPY_HISTORY(
               TABLE_NAME => 'SALES_ANALYTICS.BRONZE.LEAD_ACTIVITIES_RAW',
               START_TIME => DATEADD(hour, -6, CURRENT_TIMESTAMP())))
        WHERE ERROR_COUNT > 0 OR STATUS <> 'Loaded'
      UNION ALL
      SELECT 1 FROM TABLE(SALES_ANALYTICS.INFORMATION_SCHEMA.COPY_HISTORY(
               TABLE_NAME => 'SALES_ANALYTICS.BRONZE.CUSTOM_ACTIVITIES_RAW',
               START_TIME => DATEADD(hour, -6, CURRENT_TIMESTAMP())))
        WHERE ERROR_COUNT > 0 OR STATUS <> 'Loaded'
      UNION ALL
      SELECT 1 FROM TABLE(SALES_ANALYTICS.INFORMATION_SCHEMA.COPY_HISTORY(
               TABLE_NAME => 'SALES_ANALYTICS.BRONZE.CLOSE_CRM_USERS_RAW',
               START_TIME => DATEADD(hour, -6, CURRENT_TIMESTAMP())))
        WHERE ERROR_COUNT > 0 OR STATUS <> 'Loaded'
      UNION ALL
      SELECT 1 FROM TABLE(SALES_ANALYTICS.INFORMATION_SCHEMA.COPY_HISTORY(
               TABLE_NAME => 'SALES_ANALYTICS.BRONZE.LEADS_RAW',
               START_TIME => DATEADD(hour, -6, CURRENT_TIMESTAMP())))
        WHERE ERROR_COUNT > 0 OR STATUS <> 'Loaded'
    ));

  -- 2. A null activity id means the flatten broke.
  LET null_activity_ids INTEGER := (
    SELECT COUNT(*) FROM SILVER.LEAD_ACTIVITIES_PROCESSED WHERE ACTIVITY_ID IS NULL);

  -- 3. An activity referencing a user the roster does not hold.
  LET unmatched_users INTEGER := (
    SELECT COUNT(*)
    FROM SILVER.LEAD_ACTIVITIES_PROCESSED a
    LEFT JOIN SILVER.CLOSE_CRM_USERS_PROCESSED u ON u.USER_ID = a.USER_ID
    WHERE a.USER_ID IS NOT NULL AND u.USER_ID IS NULL);

  -- 4. A field id in the data with no dictionary entry. This is the check
  --    that catches the alphabetical-ordering assumption in the regex
  --    extraction failing.
  LET unresolved_fields INTEGER := (
    SELECT COUNT(*) FROM (
      SELECT DISTINCT REPLACE(kv.key, 'custom.', '') AS field_id
      FROM SILVER.CUSTOM_ACTIVITIES_ALL_LEADS_DETAILS det,
           LATERAL FLATTEN(input => det.WRAPPED_ACTIVITIES) kv
    ) u
    WHERE u.field_id NOT IN (
      SELECT DISTINCT CUSTOM_ACTIVITY_OUTCOME_ID FROM SILVER.CUSTOM_ACTIVITIES));

  -- 5. Summary rows holding an activity type id it cannot name, beyond the
  --    known orphans: activities typed CustomActivity that carry no
  --    custom.* keys at all and so have nothing to join on. Excess above
  --    that count means a stale input table.
  LET unresolved_types INTEGER := (
    SELECT SUM(IFF(CUSTOM_ACTIVITY_ID IS NOT NULL AND CUSTOM_ACTIVITY IS NULL, 1, 0))
    FROM SILVER.LEADS_ACTIVITIES_SUMMARY);

  LET orphan_activities INTEGER := (
    SELECT COUNT(*)
    FROM SILVER.LEAD_ACTIVITIES_PROCESSED act
    LEFT JOIN SILVER.CUSTOM_ACTIVITIES_ALL_LEADS_DETAILS det
           ON det.ACTIVITY_ID = act.ACTIVITY_ID
    WHERE act.TYPE = 'CustomActivity' AND det.ACTIVITY_ID IS NULL);

  LET unresolved_excess INTEGER := unresolved_types - orphan_activities;

  -- 6. Each report must sum to its own source view. A non-zero total is a
  --    join dropping rows. This is the check that found eight strategy
  --    calls with a null closer name being zeroed by the spine join.
  LET closer_gap INTEGER := (
    SELECT (SELECT COUNT(*) FROM ALL_STRATEGIES_DETAILS)
         - (SELECT SUM(CALL_BOOKED) FROM RPT_CLOSER));

  LET outbound_gap INTEGER := (
    SELECT (SELECT COUNT(*) FROM OUTBOUND_STRATEGIES_BOOKED)
         - (SELECT SUM(total_outbound_calls) FROM RPT_OUTBOUND_SETTER));

  LET inbound_gap INTEGER := (
    SELECT (SELECT COUNT(*) FROM INBOUND_STRATEGIES_BOOKED)
         - (SELECT SUM(inbound_booked) FROM RPT_INBOUND_SETTER));

  LET conservation_gap INTEGER := ABS(closer_gap) + ABS(outbound_gap) + ABS(inbound_gap);

  -- 7. A floor, not an equality. An empty dictionary means the extraction
  --    produced nothing from a non-empty payload, and every name in every
  --    report goes null. A dictionary that merely changed size is news,
  --    and is recorded below rather than raised.
  LET dictionary_pairs INTEGER := (SELECT COUNT(*) FROM SILVER.CUSTOM_ACTIVITIES);

  -- ---------------- reported measurements ----------------

  -- 8. Setter-day cells showing more strategy calls than sets. Structural,
  --    caused by ALL_STRATEGIES_DETAILS running ~1.5 rows per lead. Held
  --    at 1.38% across 797 and 869 cells, so it is not settling.
  LET set_to_show_pct NUMBER(38,4) := (
    SELECT ROUND(100.0 * SUM(IFF(set_to_show_rate > 1, 1, 0)) / NULLIF(COUNT(*), 0), 4)
    FROM RPT_OUTBOUND_SETTER WHERE outbound_set > 0);

  -- 9. Strategy calls with no booking dial or triage to trace back to.
  --    Moves with the inbound/outbound/direct mix, so no threshold fits.
  --    Watch the trend: 46.5% at 60 days, 42.8% at 91.
  LET untraced_pct NUMBER(38,4) := (
    SELECT ROUND(100.0 * SUM(IFF(o.SC_ROW_KEY IS NULL AND i.SC_ROW_KEY IS NULL, 1, 0))
                 / NULLIF(COUNT(*), 0), 4)
    FROM (SELECT ROW_NUMBER() OVER (ORDER BY LEAD_ID, ACTIVITY_LOG_DATE) AS SC_ROW_KEY
          FROM ALL_STRATEGIES_DETAILS) k
    LEFT JOIN OUTBOUND_SC_ATTRIBUTED o ON o.SC_ROW_KEY = k.SC_ROW_KEY
    LEFT JOIN INBOUND_SC_ATTRIBUTED  i ON i.SC_ROW_KEY = k.SC_ROW_KEY);

  -- 10 and 11. Dictionary shape. A change here means the source added or
  --    retired a custom field or activity type: the schema-evolution
  --    signal, which should arrive as news rather than as an outage.
  LET activity_types INTEGER := (
    SELECT COUNT(DISTINCT CUSTOM_ACTIVITY_ID) FROM SILVER.CUSTOM_ACTIVITIES);

  LET distinct_fields INTEGER := (
    SELECT COUNT(DISTINCT CUSTOM_ACTIVITY_OUTCOME_ID) FROM SILVER.CUSTOM_ACTIVITIES);

  -- ---------------- record, then judge ----------------

  INSERT INTO RUN_METRICS (RUN_AT, METRIC, VALUE, SEVERITY, BREACHED)
  SELECT :run_ts, 'bronze_load_errors',       :bronze_errors,     'halt',   :bronze_errors     > 0
  UNION ALL SELECT :run_ts, 'null_activity_ids',      :null_activity_ids, 'halt',   :null_activity_ids > 0
  UNION ALL SELECT :run_ts, 'unmatched_user_ids',     :unmatched_users,   'halt',   :unmatched_users   > 0
  UNION ALL SELECT :run_ts, 'unresolved_fields',      :unresolved_fields, 'halt',   :unresolved_fields > 0
  UNION ALL SELECT :run_ts, 'unresolved_types_excess',:unresolved_excess, 'halt',   :unresolved_excess > 0
  UNION ALL SELECT :run_ts, 'conservation_gap',       :conservation_gap,  'halt',   :conservation_gap  > 0
  UNION ALL SELECT :run_ts, 'dictionary_pairs',       :dictionary_pairs,  'halt',   :dictionary_pairs  = 0
  UNION ALL SELECT :run_ts, 'set_to_show_pct',        :set_to_show_pct,   'report', FALSE
  UNION ALL SELECT :run_ts, 'untraced_pct',           :untraced_pct,      'report', FALSE
  UNION ALL SELECT :run_ts, 'activity_types',         :activity_types,    'report', FALSE
  UNION ALL SELECT :run_ts, 'distinct_fields',        :distinct_fields,   'report', FALSE;

  breaches := (SELECT COUNT(*) FROM RUN_METRICS WHERE RUN_AT = :run_ts AND BREACHED);

  IF (breaches > 0) THEN
    RAISE validation_failed;
  END IF;

  RETURN 'validation passed: ' || :dictionary_pairs || ' dictionary pairs, '
         || :untraced_pct || '% untraced, ' || :set_to_show_pct || '% cells over one';
END;
$$;

-- Run it by hand:   CALL SALES_ANALYTICS.GOLD.SP_VALIDATE();
--
-- Read the trend:
--   SELECT RUN_AT::DATE AS DAY, METRIC, VALUE
--   FROM SALES_ANALYTICS.GOLD.RUN_METRICS
--   WHERE SEVERITY = 'report'
--   ORDER BY METRIC, RUN_AT;
--
-- Read a failure:
--   SELECT * FROM SALES_ANALYTICS.GOLD.RUN_METRICS
--   WHERE BREACHED ORDER BY RUN_AT DESC;
