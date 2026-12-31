-- =====================================================================
-- tasks.sql  --  Streams and Tasks orchestration.
--
-- Run order: bronze.sql, silver.sql, gold.sql, validate.sql, then this.
-- Those files create the tables, views and procedures. This file creates
-- only what runs them on a schedule.
--
-- The laptop half of the schedule is not here and cannot be: export.py
-- and upload.py run on Nick's machine under Windows Task Scheduler.
-- This DAG starts after the upload lands.
-- =====================================================================

USE ROLE ACCOUNTADMIN;
USE DATABASE SALES_ANALYTICS;
USE SCHEMA SILVER;
USE WAREHOUSE SALES_WH;

-- ---------------------------------------------------------------------
-- 1. THE GATE.
--
--    An append-only stream on the activities table. If it holds rows,
--    the morning upload landed. All four Bronze tables arrive in the
--    same upload, so one stream answers for all of them.
--
--    The root task consumes it, which advances its offset. A day the
--    upload fails, the DAG does not fire; the next successful day picks
--    up both days, because the transients rebuild from the whole Bronze
--    table rather than from the stream. A missed day self-heals.
-- ---------------------------------------------------------------------

CREATE STREAM IF NOT EXISTS SALES_ANALYTICS.BRONZE.LEAD_ACTIVITIES_STREAM
  ON TABLE SALES_ANALYTICS.BRONZE.LEAD_ACTIVITIES_RAW
  APPEND_ONLY = TRUE;

CREATE TABLE IF NOT EXISTS SALES_ANALYTICS.SILVER.PIPELINE_ARRIVALS (
  RUN_AT      TIMESTAMP_NTZ,
  BRONZE_ROWS NUMBER
);

-- ---------------------------------------------------------------------
-- 2a. BRONZE LOAD.
--
--    Four COPY INTO statements, verbatim from bronze.sql. Snowflake's
--    load metadata remembers which files it has already read for 64
--    days, so re-running costs nothing and loads only what is new.
--    That metadata is the real gate here: a morning where the laptop
--    never uploaded leaves nothing for the COPY to find.
--
--    The stream is read after the load, to record how many activity
--    rows arrived. It does NOT gate the DAG. Gating on it would be
--    circular, because this task is what puts rows in Bronze in the
--    first place, and the Silver merges are hash-keyed and idempotent,
--    so a run on a day nothing landed updates nothing.
-- ---------------------------------------------------------------------

CREATE OR REPLACE PROCEDURE SALES_ANALYTICS.BRONZE.SP_LOAD_BRONZE()
RETURNS STRING
LANGUAGE SQL
AS
$$
DECLARE
  n_arrived INTEGER DEFAULT 0;
BEGIN

  COPY INTO SALES_ANALYTICS.BRONZE.LEAD_ACTIVITIES_RAW (JSON_OBJECT, INSERT_DATE)
  FROM (SELECT $1:raw_data,
               $1:insert_date::TIMESTAMP_NTZ
        FROM @SALES_ANALYTICS.BRONZE.SALES_STAGE/sales_analytics/lead_activites_raw/)
  FILE_FORMAT = (FORMAT_NAME = SALES_ANALYTICS.BRONZE.JSON_NDJSON)
  ON_ERROR = 'CONTINUE';

  COPY INTO SALES_ANALYTICS.BRONZE.CUSTOM_ACTIVITIES_RAW (JSON_OBJECT, INSERT_DATE)
  FROM (SELECT $1:raw_data:JSON_OBJECT,
               $1:insert_date::TIMESTAMP_NTZ
        FROM @SALES_ANALYTICS.BRONZE.SALES_STAGE/sales_analytics/custom_activites_raw/)
  FILE_FORMAT = (FORMAT_NAME = SALES_ANALYTICS.BRONZE.JSON_NDJSON)
  ON_ERROR = 'CONTINUE';

  COPY INTO SALES_ANALYTICS.BRONZE.CLOSE_CRM_USERS_RAW (JSON_OBJECT, INSERT_DATE)
  FROM (SELECT $1:raw_data:JSON_OBJECT,
               $1:insert_date::TIMESTAMP_NTZ
        FROM @SALES_ANALYTICS.BRONZE.SALES_STAGE/sales_analytics/close_crm_users_raw/)
  FILE_FORMAT = (FORMAT_NAME = SALES_ANALYTICS.BRONZE.JSON_NDJSON)
  ON_ERROR = 'CONTINUE';

  COPY INTO SALES_ANALYTICS.BRONZE.LEADS_RAW (JSON_OBJECT, INSERT_DATE)
  FROM (SELECT $1:raw_data,
               $1:insert_date::TIMESTAMP_NTZ
        FROM @SALES_ANALYTICS.BRONZE.SALES_STAGE/sales_analytics/leads_raw/)
  FILE_FORMAT = (FORMAT_NAME = SALES_ANALYTICS.BRONZE.JSON_NDJSON)
  ON_ERROR = 'CONTINUE';

  n_arrived := (SELECT COUNT(*)
                FROM SALES_ANALYTICS.BRONZE.LEAD_ACTIVITIES_STREAM);

  INSERT INTO SALES_ANALYTICS.SILVER.PIPELINE_ARRIVALS (RUN_AT, BRONZE_ROWS)
  SELECT CURRENT_TIMESTAMP(), COUNT(*)
  FROM SALES_ANALYTICS.BRONZE.LEAD_ACTIVITIES_STREAM;

  RETURN 'bronze loaded, ' || :n_arrived || ' new activity rows';
END;
$$;


-- ---------------------------------------------------------------------
-- 2. BRANCH PROCEDURES.
--
--    A task body is one statement. Each branch is several, so each
--    branch is a procedure. Bodies are the statements from silver.sql
--    verbatim, fully qualified so they resolve from any session.
--
--    Each returns its merge row counts. That string lands in
--    TASK_HISTORY, so the task log shows what moved without a query.
-- ---------------------------------------------------------------------

CREATE OR REPLACE PROCEDURE SALES_ANALYTICS.SILVER.SP_SILVER_ACTIVITIES()
RETURNS STRING
LANGUAGE SQL
AS
$$
DECLARE
  n_activities INTEGER DEFAULT 0;
  n_email      INTEGER DEFAULT 0;
  n_details    INTEGER DEFAULT 0;
BEGIN

  CREATE OR REPLACE TRANSIENT TABLE SALES_ANALYTICS.SILVER.LEAD_ACTIVITIES_PROCESSED_TRANSIENT AS
  SELECT JSON_OBJECT, INSERT_DATE
  FROM SALES_ANALYTICS.BRONZE.LEAD_ACTIVITIES_RAW;

  MERGE INTO SALES_ANALYTICS.SILVER.LEAD_ACTIVITIES_PROCESSED t
  USING (
    SELECT
      ACTIVITY_ID, LEAD_ID, CONTACT_ID, USER_ID, TYPE, TEXT,
      CREATED_BY_NAME, UPDATED_BY_NAME, ATTENDEES, CUSTOM_ACTIVITY_ID,
      MEETING_STARTS_AT, MEETING_END_AT, MEETING_STATUS,
      ACTIVITY_AT, DATE_CREATED, DATE_UPDATED,
      CREATED_BY_USER, UPDATED_BY_USER, SNAPSHOT_DATE,
      MD5(
        COALESCE(ACTIVITY_ID,       '') || CHAR(31) ||
        COALESCE(LEAD_ID,           '') || CHAR(31) ||
        COALESCE(CONTACT_ID,        '') || CHAR(31) ||
        COALESCE(USER_ID,           '') || CHAR(31) ||
        COALESCE(TYPE,              '') || CHAR(31) ||
        COALESCE(TEXT,              '') || CHAR(31) ||
        COALESCE(CREATED_BY_NAME,   '') || CHAR(31) ||
        COALESCE(UPDATED_BY_NAME,   '') || CHAR(31) ||
        COALESCE(TO_JSON(ATTENDEES),'') || CHAR(31) ||
        COALESCE(CUSTOM_ACTIVITY_ID,'') || CHAR(31) ||
        COALESCE(TO_VARCHAR(MEETING_STARTS_AT,'YYYYMMDDHH24MISSFF9'),'') || CHAR(31) ||
        COALESCE(TO_VARCHAR(MEETING_END_AT,   'YYYYMMDDHH24MISSFF9'),'') || CHAR(31) ||
        COALESCE(MEETING_STATUS,    '') || CHAR(31) ||
        COALESCE(TO_VARCHAR(ACTIVITY_AT,      'YYYYMMDDHH24MISSFF9'),'') || CHAR(31) ||
        COALESCE(TO_VARCHAR(DATE_CREATED,     'YYYYMMDDHH24MISSFF9'),'') || CHAR(31) ||
        COALESCE(TO_VARCHAR(DATE_UPDATED,     'YYYYMMDDHH24MISSFF9'),'') || CHAR(31) ||
        COALESCE(CREATED_BY_USER,   '') || CHAR(31) ||
        COALESCE(UPDATED_BY_USER,   '')
      ) AS MD5_HASH
    FROM (
      SELECT
        f.value:id::STRING                      AS ACTIVITY_ID,
        f.value:lead_id::STRING                 AS LEAD_ID,
        f.value:contact_id::STRING              AS CONTACT_ID,
        f.value:user_id::STRING                 AS USER_ID,
        f.value:_type::STRING                   AS TYPE,
        f.value:text::STRING                    AS TEXT,
        f.value:created_by_name::STRING         AS CREATED_BY_NAME,
        f.value:updated_by_name::STRING         AS UPDATED_BY_NAME,
        f.value:attendees                       AS ATTENDEES,
        f.value:custom_activity_type_id::STRING AS CUSTOM_ACTIVITY_ID,
        f.value:starts_at::TIMESTAMP_NTZ        AS MEETING_STARTS_AT,
        f.value:ends_at::TIMESTAMP_NTZ          AS MEETING_END_AT,
        CASE WHEN f.value:_type::STRING = 'Meeting'
             THEN f.value:status::STRING END    AS MEETING_STATUS,
        f.value:activity_at::TIMESTAMP_NTZ      AS ACTIVITY_AT,
        f.value:date_created::TIMESTAMP_NTZ     AS DATE_CREATED,
        f.value:date_updated::TIMESTAMP_NTZ     AS DATE_UPDATED,
        f.value:created_by::STRING              AS CREATED_BY_USER,
        f.value:updated_by::STRING              AS UPDATED_BY_USER,
        x.INSERT_DATE                            AS SNAPSHOT_DATE
      FROM SALES_ANALYTICS.SILVER.LEAD_ACTIVITIES_PROCESSED_TRANSIENT x,
           LATERAL FLATTEN(input => x.JSON_OBJECT:data) f
    )
    QUALIFY ROW_NUMBER() OVER (
      PARTITION BY LEAD_ID, ACTIVITY_ID
      ORDER BY ACTIVITY_AT   DESC NULLS LAST,
             DATE_UPDATED  DESC NULLS LAST,
             SNAPSHOT_DATE DESC NULLS LAST,
             MD5_HASH
    ) = 1
  ) s
  ON EQUAL_NULL(t.LEAD_ID, s.LEAD_ID) AND t.ACTIVITY_ID = s.ACTIVITY_ID
  WHEN MATCHED AND t.MD5_HASH <> s.MD5_HASH THEN UPDATE SET
    t.LEAD_ID            = s.LEAD_ID,
    t.CONTACT_ID         = s.CONTACT_ID,
    t.USER_ID            = s.USER_ID,
    t.TYPE               = s.TYPE,
    t.TEXT               = s.TEXT,
    t.CREATED_BY_NAME    = s.CREATED_BY_NAME,
    t.UPDATED_BY_NAME    = s.UPDATED_BY_NAME,
    t.ATTENDEES          = s.ATTENDEES,
    t.CUSTOM_ACTIVITY_ID = s.CUSTOM_ACTIVITY_ID,
    t.MEETING_STARTS_AT  = s.MEETING_STARTS_AT,
    t.MEETING_END_AT     = s.MEETING_END_AT,
    t.MEETING_STATUS     = s.MEETING_STATUS,
    t.ACTIVITY_AT        = s.ACTIVITY_AT,
    t.DATE_CREATED       = s.DATE_CREATED,
    t.DATE_UPDATED       = s.DATE_UPDATED,
    t.CREATED_BY_USER    = s.CREATED_BY_USER,
    t.UPDATED_BY_USER    = s.UPDATED_BY_USER,
    t.UPDATE_DATE        = CURRENT_TIMESTAMP(),
    t.MD5_HASH           = s.MD5_HASH
  WHEN NOT MATCHED THEN INSERT (
    ACTIVITY_ID, LEAD_ID, CONTACT_ID, USER_ID, TYPE, TEXT,
    CREATED_BY_NAME, UPDATED_BY_NAME, ATTENDEES, CUSTOM_ACTIVITY_ID,
    MEETING_STARTS_AT, MEETING_END_AT, MEETING_STATUS,
    ACTIVITY_AT, DATE_CREATED, DATE_UPDATED,
    CREATED_BY_USER, UPDATED_BY_USER,
    INSERT_DATE, UPDATE_DATE, MD5_HASH
  ) VALUES (
    s.ACTIVITY_ID, s.LEAD_ID, s.CONTACT_ID, s.USER_ID, s.TYPE, s.TEXT,
    s.CREATED_BY_NAME, s.UPDATED_BY_NAME, s.ATTENDEES, s.CUSTOM_ACTIVITY_ID,
    s.MEETING_STARTS_AT, s.MEETING_END_AT, s.MEETING_STATUS,
    s.ACTIVITY_AT, s.DATE_CREATED, s.DATE_UPDATED,
    s.CREATED_BY_USER, s.UPDATED_BY_USER,
    CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP(), s.MD5_HASH
  );

  n_activities := SQLROWCOUNT;

  MERGE INTO SALES_ANALYTICS.SILVER.LEAD_ACTIVITIES_EMAIL target
  USING (
    SELECT
      f.value:lead_id::STRING             AS LEAD_ID,
      f.value:activity_at::TIMESTAMP_NTZ  AS ACTIVITY_AT,
      f.value:attachments                 AS ATTACHMENTS_JSON,
      f.value:body_text::STRING           AS BODY_TEXT,
      f.value:date_created::TIMESTAMP_NTZ AS DATE_CREATED,
      f.value:date_updated::TIMESTAMP_NTZ AS DATE_UPDATED,
      f.value:direction::STRING           AS DIRECTION,
      f.value:envelope                    AS ENVELOPE_JSON,
      f.value:envelope:sender             AS SENDER_JSON,
      f.value:id::STRING                  AS ACTIVITY_ID,
      f.value:opens                       AS OPENS_JSON,
      f.value:sender::STRING              AS SENDER,
      f.value:status::STRING              AS STATUS,
      f.value:subject::STRING             AS SUBJECT,
      f.value                             AS JSON_PAYLOAD,
      f.value:user_id::STRING             AS USER_ID,
      f.value:user_name::STRING           AS USER_NAME,
      f.value:template_id::STRING         AS TEMPLATE_ID,
      f.value:template_name::STRING       AS TEMPLATE_NAME,
      f.value:date_sent::TIMESTAMP_NTZ    AS DATE_SENT,
      f.value:has_reply::BOOLEAN          AS HAS_REPLY
    FROM SALES_ANALYTICS.SILVER.LEAD_ACTIVITIES_PROCESSED_TRANSIENT t,
         LATERAL FLATTEN(input => t.JSON_OBJECT:data) f
    WHERE f.value:_type::STRING = 'Email'
    QUALIFY ROW_NUMBER() OVER (
      PARTITION BY f.value:id::STRING
      ORDER BY f.value:date_updated::TIMESTAMP_NTZ DESC
    ) = 1
  ) source
  ON target.ACTIVITY_ID = source.ACTIVITY_ID
  WHEN NOT MATCHED THEN INSERT
    (LEAD_ID, ACTIVITY_AT, ATTACHMENTS_JSON, BODY_TEXT, DATE_CREATED, DATE_UPDATED,
     DIRECTION, ENVELOPE_JSON, SENDER_JSON, ACTIVITY_ID, OPENS_JSON, SENDER, STATUS,
     SUBJECT, JSON_PAYLOAD, USER_ID, USER_NAME, TEMPLATE_ID, TEMPLATE_NAME,
     DATE_SENT, HAS_REPLY, INSERT_DATE)
  VALUES
    (source.LEAD_ID, source.ACTIVITY_AT, source.ATTACHMENTS_JSON, source.BODY_TEXT,
     source.DATE_CREATED, source.DATE_UPDATED, source.DIRECTION, source.ENVELOPE_JSON,
     source.SENDER_JSON, source.ACTIVITY_ID, source.OPENS_JSON, source.SENDER, source.STATUS,
     source.SUBJECT, source.JSON_PAYLOAD, source.USER_ID, source.USER_NAME,
     source.TEMPLATE_ID, source.TEMPLATE_NAME, source.DATE_SENT, source.HAS_REPLY,
     CURRENT_TIMESTAMP());

  n_email := SQLROWCOUNT;

  MERGE INTO SALES_ANALYTICS.SILVER.CUSTOM_ACTIVITIES_ALL_LEADS_DETAILS target
  USING (
    SELECT LEAD_ID, ACTIVITY_ID, ACTIVITY_AT, WRAPPED_ACTIVITIES,
           MD5(TO_JSON(WRAPPED_ACTIVITIES)) AS MD5_HASH
    FROM (
      SELECT d.LEAD_ID,
             d.ACTIVITY_ID,
             d.ACTIVITY_AT,
             OBJECT_AGG(kv.key, kv.value) AS WRAPPED_ACTIVITIES
      FROM (
        SELECT f.value:lead_id::STRING            AS LEAD_ID,
               f.value:id::STRING                 AS ACTIVITY_ID,
               f.value:activity_at::TIMESTAMP_NTZ AS ACTIVITY_AT,
               f.value                            AS ACTIVITY
        FROM SALES_ANALYTICS.SILVER.LEAD_ACTIVITIES_PROCESSED_TRANSIENT t,
             LATERAL FLATTEN(input => t.JSON_OBJECT:data) f
        QUALIFY ROW_NUMBER() OVER (
                  PARTITION BY f.value:lead_id::STRING, f.value:id::STRING
                  ORDER BY f.value:activity_at::TIMESTAMP_NTZ  DESC NULLS LAST,
                           f.value:date_updated::TIMESTAMP_NTZ DESC NULLS LAST
                ) = 1
      ) d,
      LATERAL FLATTEN(input => d.ACTIVITY) kv
      WHERE kv.key LIKE 'custom.%'
      GROUP BY 1, 2, 3
    )
  ) source
  ON EQUAL_NULL(target.LEAD_ID, source.LEAD_ID)
     AND target.ACTIVITY_ID = source.ACTIVITY_ID
  WHEN MATCHED AND target.MD5_HASH IS DISTINCT FROM source.MD5_HASH THEN UPDATE SET
    target.LEAD_ID            = source.LEAD_ID,
    target.ACTIVITY_AT        = source.ACTIVITY_AT,
    target.WRAPPED_ACTIVITIES = source.WRAPPED_ACTIVITIES,
    target.MD5_HASH           = source.MD5_HASH,
    target.UPDATE_DATE        = CURRENT_TIMESTAMP()
  WHEN NOT MATCHED THEN INSERT
    (LEAD_ID, ACTIVITY_ID, ACTIVITY_AT, WRAPPED_ACTIVITIES,
     INSERT_DATE, UPDATE_DATE, MD5_HASH)
  VALUES
    (source.LEAD_ID, source.ACTIVITY_ID, source.ACTIVITY_AT, source.WRAPPED_ACTIVITIES,
     CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP(), source.MD5_HASH);

  n_details := SQLROWCOUNT;

  RETURN 'activities ' || :n_activities
      || ', email ' || :n_email
      || ', details ' || :n_details;
END;
$$;


CREATE OR REPLACE PROCEDURE SALES_ANALYTICS.SILVER.SP_SILVER_DICTIONARY()
RETURNS STRING
LANGUAGE SQL
AS
$$
DECLARE
  n_dictionary INTEGER DEFAULT 0;
BEGIN

  CREATE OR REPLACE TRANSIENT TABLE SALES_ANALYTICS.SILVER.CUSTOM_ACTIVITIES_TRANSIENT AS
  SELECT JSON_OBJECT, INSERT_DATE
  FROM SALES_ANALYTICS.BRONZE.CUSTOM_ACTIVITIES_RAW
  QUALIFY ROW_NUMBER() OVER (
            PARTITION BY MD5(TO_VARCHAR(JSON_OBJECT))
            ORDER BY INSERT_DATE DESC
          ) = 1;

  MERGE INTO SALES_ANALYTICS.SILVER.CUSTOM_ACTIVITIES target
  USING (
    SELECT CUSTOM_ACTIVITY_ID, CUSTOM_ACTIVITY_NAME,
           CUSTOM_ACTIVITY_OUTCOME_ID, CUSTOM_ACTIVITY_OUTCOME_NAME,
           MD5(COALESCE(CUSTOM_ACTIVITY_NAME, '')          || CHAR(31) ||
               COALESCE(CUSTOM_ACTIVITY_OUTCOME_NAME, '')) AS MD5_HASH
    FROM SALES_ANALYTICS.SILVER.CUSTOM_ACTIVITY_PAIRS_EXTRACT
    QUALIFY ROW_NUMBER() OVER (
      PARTITION BY CUSTOM_ACTIVITY_ID, CUSTOM_ACTIVITY_OUTCOME_ID
      ORDER BY CUSTOM_ACTIVITY_OUTCOME_NAME
    ) = 1
  ) source
  ON  target.CUSTOM_ACTIVITY_ID         = source.CUSTOM_ACTIVITY_ID
  AND target.CUSTOM_ACTIVITY_OUTCOME_ID = source.CUSTOM_ACTIVITY_OUTCOME_ID
  WHEN MATCHED AND target.MD5_HASH IS DISTINCT FROM source.MD5_HASH THEN UPDATE SET
    target.CUSTOM_ACTIVITY_NAME         = source.CUSTOM_ACTIVITY_NAME,
    target.CUSTOM_ACTIVITY_OUTCOME_NAME = source.CUSTOM_ACTIVITY_OUTCOME_NAME,
    target.MD5_HASH                     = source.MD5_HASH,
    target.UPDATE_DATE                  = CURRENT_TIMESTAMP()
  WHEN NOT MATCHED THEN INSERT
    (CUSTOM_ACTIVITY_ID, CUSTOM_ACTIVITY_NAME,
     CUSTOM_ACTIVITY_OUTCOME_ID, CUSTOM_ACTIVITY_OUTCOME_NAME,
     MD5_HASH, INSERT_DATE, UPDATE_DATE)
  VALUES
    (source.CUSTOM_ACTIVITY_ID, source.CUSTOM_ACTIVITY_NAME,
     source.CUSTOM_ACTIVITY_OUTCOME_ID, source.CUSTOM_ACTIVITY_OUTCOME_NAME,
     source.MD5_HASH, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP());

  n_dictionary := SQLROWCOUNT;

  RETURN 'dictionary ' || :n_dictionary;
END;
$$;


CREATE OR REPLACE PROCEDURE SALES_ANALYTICS.SILVER.SP_SILVER_USERS()
RETURNS STRING
LANGUAGE SQL
AS
$$
DECLARE
  n_users INTEGER DEFAULT 0;
BEGIN

  CREATE OR REPLACE TRANSIENT TABLE SALES_ANALYTICS.SILVER.CLOSE_CRM_USERS_TRANSIENT AS
  SELECT JSON_OBJECT, INSERT_DATE
  FROM SALES_ANALYTICS.BRONZE.CLOSE_CRM_USERS_RAW
  QUALIFY ROW_NUMBER() OVER (
            PARTITION BY MD5(TO_VARCHAR(JSON_OBJECT))
            ORDER BY INSERT_DATE DESC
          ) = 1;

  CREATE OR REPLACE TRANSIENT TABLE SALES_ANALYTICS.SILVER.CLOSE_CRM_USERS_PARSED_TRANSIENT AS
  SELECT * FROM SALES_ANALYTICS.SILVER.CLOSE_CRM_USERS_EXTRACT;

  MERGE INTO SALES_ANALYTICS.SILVER.CLOSE_CRM_USERS_PROCESSED target
  USING (
    SELECT USER_ID, EMAIL, FIRST_NAME, LAST_NAME, DATE_UPDATED,
           COALESCE(
             NULLIF(TRIM(COALESCE(FIRST_NAME,'') || ' ' || COALESCE(LAST_NAME,'')), ''),
             EMAIL
           ) AS DISPLAY_NAME
    FROM SALES_ANALYTICS.SILVER.CLOSE_CRM_USERS_PARSED_TRANSIENT
    QUALIFY ROW_NUMBER() OVER (
      PARTITION BY USER_ID
      ORDER BY DATE_UPDATED DESC, FIRST_NAME NULLS LAST, LAST_NAME NULLS LAST, EMAIL
    ) = 1
  ) source
  ON target.USER_ID = source.USER_ID
  WHEN MATCHED AND (
       target.EMAIL               IS DISTINCT FROM source.EMAIL
    OR target.FIRST_NAME          IS DISTINCT FROM source.FIRST_NAME
    OR target.LAST_NAME           IS DISTINCT FROM source.LAST_NAME
    OR target.SOURCE_DATE_UPDATED IS DISTINCT FROM source.DATE_UPDATED
  ) THEN UPDATE SET
    target.EMAIL               = source.EMAIL,
    target.FIRST_NAME          = source.FIRST_NAME,
    target.LAST_NAME           = source.LAST_NAME,
    target.DISPLAY_NAME        = source.DISPLAY_NAME,
    target.SOURCE_DATE_UPDATED = source.DATE_UPDATED,
    target.UPDATE_DATE         = CURRENT_TIMESTAMP()
  WHEN NOT MATCHED THEN INSERT
    (USER_ID, EMAIL, FIRST_NAME, LAST_NAME, DISPLAY_NAME,
     SOURCE_DATE_UPDATED, INSERT_DATE, UPDATE_DATE)
  VALUES
    (source.USER_ID, source.EMAIL, source.FIRST_NAME, source.LAST_NAME, source.DISPLAY_NAME,
     source.DATE_UPDATED, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP());

  n_users := SQLROWCOUNT;

  RETURN 'users ' || :n_users;
END;
$$;


CREATE OR REPLACE PROCEDURE SALES_ANALYTICS.GOLD.SP_EXPORT_REPORTS()
RETURNS STRING
LANGUAGE SQL
AS
$$
BEGIN

  COPY INTO @SALES_ANALYTICS.BRONZE.SALES_STAGE/dea_setter_report/inbound/inbound_setter_report.csv
  FROM (SELECT * FROM SALES_ANALYTICS.GOLD.RPT_INBOUND_SETTER ORDER BY triage_date, setter)
  FILE_FORMAT = (FORMAT_NAME = SALES_ANALYTICS.GOLD.REPORT_CSV)
  HEADER = TRUE SINGLE = TRUE OVERWRITE = TRUE;

  COPY INTO @SALES_ANALYTICS.BRONZE.SALES_STAGE/dea_setter_report/outbound/outbound_setter_report.csv
  FROM (SELECT * FROM SALES_ANALYTICS.GOLD.RPT_OUTBOUND_SETTER ORDER BY dial_date, setter)
  FILE_FORMAT = (FORMAT_NAME = SALES_ANALYTICS.GOLD.REPORT_CSV)
  HEADER = TRUE SINGLE = TRUE OVERWRITE = TRUE;

  COPY INTO @SALES_ANALYTICS.BRONZE.SALES_STAGE/dea_closer_report/closer_report/closer_report.csv
  FROM (SELECT * FROM SALES_ANALYTICS.GOLD.RPT_CLOSER ORDER BY call_year_month, CLOSER_NAME)
  FILE_FORMAT = (FORMAT_NAME = SALES_ANALYTICS.GOLD.REPORT_CSV)
  HEADER = TRUE SINGLE = TRUE OVERWRITE = TRUE;

  COPY INTO @SALES_ANALYTICS.BRONZE.SALES_STAGE/dea_closer_report/objections_faced/objections_faced_report.csv
  FROM (SELECT * FROM SALES_ANALYTICS.GOLD.RPT_OBJECTIONS_FACED ORDER BY activity_date, closer_name)
  FILE_FORMAT = (FORMAT_NAME = SALES_ANALYTICS.GOLD.REPORT_CSV)
  HEADER = TRUE SINGLE = TRUE OVERWRITE = TRUE;

  RETURN 'four reports written to stage';
END;
$$;

-- ---------------------------------------------------------------------
-- 3. THE DAG.
--
--    Root loads Bronze from the stage at 16:00 UTC, clearing the
--    laptop job in both DST seasons (13:30 summer, 14:30 winter).
--    The three Silver branches are
--    independent: different Bronze sources, different Silver targets,
--    so they run in parallel. Summary waits on all three.
--
--    Validate and export are siblings, not a chain. Validate raises on
--    a breach, which turns its task red in TASK_HISTORY, and a failed
--    task skips everything below it. Export sits beside validate rather
--    than below it so the reports are written either way, with the
--    breach recorded in RUN_METRICS.
--
--    SUSPEND_TASK_AFTER_NUM_FAILURES = 10: ten consecutive breaches
--    suspends the DAG. One bad day is a blip and should not stop the
--    reports; ten in a row is not a blip.
-- ---------------------------------------------------------------------

CREATE OR REPLACE TASK SALES_ANALYTICS.SILVER.TASK_ROOT_INGEST
  WAREHOUSE = SALES_WH
  SCHEDULE  = 'USING CRON 0 16 * * * UTC'
  SUSPEND_TASK_AFTER_NUM_FAILURES = 10
AS CALL SALES_ANALYTICS.BRONZE.SP_LOAD_BRONZE();


CREATE OR REPLACE TASK SALES_ANALYTICS.SILVER.TASK_SILVER_ACTIVITIES
  WAREHOUSE = SALES_WH
  AFTER SALES_ANALYTICS.SILVER.TASK_ROOT_INGEST
AS CALL SALES_ANALYTICS.SILVER.SP_SILVER_ACTIVITIES();


CREATE OR REPLACE TASK SALES_ANALYTICS.SILVER.TASK_SILVER_DICTIONARY
  WAREHOUSE = SALES_WH
  AFTER SALES_ANALYTICS.SILVER.TASK_ROOT_INGEST
AS CALL SALES_ANALYTICS.SILVER.SP_SILVER_DICTIONARY();


CREATE OR REPLACE TASK SALES_ANALYTICS.SILVER.TASK_SILVER_USERS
  WAREHOUSE = SALES_WH
  AFTER SALES_ANALYTICS.SILVER.TASK_ROOT_INGEST
AS CALL SALES_ANALYTICS.SILVER.SP_SILVER_USERS();


CREATE OR REPLACE TASK SALES_ANALYTICS.SILVER.TASK_SILVER_SUMMARY
  WAREHOUSE = SALES_WH
  AFTER SALES_ANALYTICS.SILVER.TASK_SILVER_ACTIVITIES,
        SALES_ANALYTICS.SILVER.TASK_SILVER_DICTIONARY,
        SALES_ANALYTICS.SILVER.TASK_SILVER_USERS
AS
CREATE OR REPLACE TABLE SALES_ANALYTICS.SILVER.LEADS_ACTIVITIES_SUMMARY AS
WITH exploded AS (
  SELECT
    act.ACTIVITY_ID, act.LEAD_ID, act.CONTACT_ID, act.USER_ID, act.TYPE, act.TEXT,
    act.CREATED_BY_NAME, act.UPDATED_BY_NAME, act.ATTENDEES, act.CUSTOM_ACTIVITY_ID,
    act.MEETING_STARTS_AT, act.MEETING_END_AT, act.MEETING_STATUS,
    act.ACTIVITY_AT, act.DATE_CREATED, act.DATE_UPDATED,
    act.CREATED_BY_USER, act.UPDATED_BY_USER,
    act.INSERT_DATE, act.UPDATE_DATE, act.MD5_HASH,
    det.WRAPPED_ACTIVITIES,
    fld.key::STRING   AS CUSTOM_KEY,
    fld.value::STRING AS CUSTOM_VALUE
  FROM SALES_ANALYTICS.SILVER.LEAD_ACTIVITIES_PROCESSED act
  LEFT JOIN SALES_ANALYTICS.SILVER.CUSTOM_ACTIVITIES_ALL_LEADS_DETAILS det
         ON det.ACTIVITY_ID = act.ACTIVITY_ID,
  LATERAL FLATTEN(input => det.WRAPPED_ACTIVITIES, OUTER => TRUE) fld
)
SELECT
  e.ACTIVITY_ID, e.LEAD_ID, e.CONTACT_ID, e.USER_ID, e.TYPE, e.TEXT,
  e.CREATED_BY_NAME, e.UPDATED_BY_NAME, e.ATTENDEES, e.CUSTOM_ACTIVITY_ID,
  e.MEETING_STARTS_AT, e.MEETING_END_AT, e.MEETING_STATUS,
  e.ACTIVITY_AT, e.DATE_CREATED, e.DATE_UPDATED,
  e.CREATED_BY_USER, e.UPDATED_BY_USER,
  e.INSERT_DATE, e.UPDATE_DATE, e.MD5_HASH,
  e.WRAPPED_ACTIVITIES,
  dict.CUSTOM_ACTIVITY_NAME         AS CUSTOM_ACTIVITY,
  dict.CUSTOM_ACTIVITY_OUTCOME_NAME AS CUSTOM_ACTIVITY_OUTCOME_NAME,
  e.CUSTOM_VALUE                    AS CUSTOM_ACTIVITY_OUTCOME,
  usr.DISPLAY_NAME                  AS DEA_INTERNAL_NAME,
  usr.EMAIL                         AS DEA_INTERNAL_EMAIL
FROM exploded e
LEFT JOIN SALES_ANALYTICS.SILVER.CUSTOM_ACTIVITIES dict
       ON dict.CUSTOM_ACTIVITY_ID         = e.CUSTOM_ACTIVITY_ID
      AND dict.CUSTOM_ACTIVITY_OUTCOME_ID = REPLACE(e.CUSTOM_KEY, 'custom.', '')
LEFT JOIN SALES_ANALYTICS.SILVER.CLOSE_CRM_USERS_PROCESSED usr
       ON usr.USER_ID = e.USER_ID;


CREATE OR REPLACE TASK SALES_ANALYTICS.SILVER.TASK_VALIDATE
  WAREHOUSE = SALES_WH
  AFTER SALES_ANALYTICS.SILVER.TASK_SILVER_SUMMARY
AS CALL SALES_ANALYTICS.GOLD.SP_VALIDATE();


CREATE OR REPLACE TASK SALES_ANALYTICS.SILVER.TASK_EXPORT
  WAREHOUSE = SALES_WH
  AFTER SALES_ANALYTICS.SILVER.TASK_SILVER_SUMMARY
AS CALL SALES_ANALYTICS.GOLD.SP_EXPORT_REPORTS();


-- ---------------------------------------------------------------------
-- 4. RESUME. Children before the root: a root cannot be resumed while
--    its children are suspended, and resuming the root is what arms
--    the schedule. Run this block last, every time the DAG is rebuilt.
-- ---------------------------------------------------------------------

ALTER TASK SALES_ANALYTICS.SILVER.TASK_EXPORT            RESUME;
ALTER TASK SALES_ANALYTICS.SILVER.TASK_VALIDATE          RESUME;
ALTER TASK SALES_ANALYTICS.SILVER.TASK_SILVER_SUMMARY    RESUME;
ALTER TASK SALES_ANALYTICS.SILVER.TASK_SILVER_USERS      RESUME;
ALTER TASK SALES_ANALYTICS.SILVER.TASK_SILVER_DICTIONARY RESUME;
ALTER TASK SALES_ANALYTICS.SILVER.TASK_SILVER_ACTIVITIES RESUME;
ALTER TASK SALES_ANALYTICS.SILVER.TASK_ROOT_INGEST       RESUME;


-- ---------------------------------------------------------------------
-- 5. OPERATING IT.
-- ---------------------------------------------------------------------
--
-- See the DAG and its state:
--   SHOW TASKS IN SCHEMA SALES_ANALYTICS.SILVER;
--
-- Last 24 hours of runs, newest first:
--   SELECT NAME, STATE, SCHEDULED_TIME, COMPLETED_TIME,
--          RETURN_VALUE, ERROR_MESSAGE
--   FROM TABLE(SALES_ANALYTICS.INFORMATION_SCHEMA.TASK_HISTORY(
--                SCHEDULED_TIME_RANGE_START =>
--                  DATEADD('hour', -24, CURRENT_TIMESTAMP())))
--   ORDER BY SCHEDULED_TIME DESC;
--
-- What the gate has seen land:
--   SELECT * FROM SALES_ANALYTICS.SILVER.PIPELINE_ARRIVALS
--   ORDER BY RUN_AT DESC;
--
-- Does the stream have anything right now:
--   SELECT SYSTEM$STREAM_HAS_DATA(
--     'SALES_ANALYTICS.BRONZE.LEAD_ACTIVITIES_STREAM');
--
-- Fire the whole DAG once, off schedule:
--   EXECUTE TASK SALES_ANALYTICS.SILVER.TASK_ROOT_INGEST;
--   -- Confirm from TASK_HISTORY whether the WHEN clause was evaluated
--   -- on a manual run before relying on this with an empty stream.
--
-- Stop everything (root first, so no new run starts mid-change):
--   ALTER TASK SALES_ANALYTICS.SILVER.TASK_ROOT_INGEST SUSPEND;
