-- =====================================================================
-- SILVER BUILD
-- Flatten, repair, dedup, hash, MERGE. Re-runnable end to end:
-- transients are rebuilt from Bronze, targets are created only if absent,
-- and every merge is MD5-guarded so reprocessing everything is a no-op.
--
-- Dependency order matters. Nothing below reads something defined after it.
-- =====================================================================

USE ROLE ACCOUNTADMIN;
USE DATABASE SALES_ANALYTICS;
USE SCHEMA SILVER;
USE WAREHOUSE SALES_WH;


-- ---------------------------------------------------------------------
-- 1. STAGING TRANSIENTS, rebuilt from Bronze each run.
--    These are disposable by design, so CREATE OR REPLACE is correct here.
-- ---------------------------------------------------------------------

CREATE OR REPLACE TRANSIENT TABLE LEAD_ACTIVITIES_PROCESSED_TRANSIENT AS
SELECT JSON_OBJECT, INSERT_DATE
FROM BRONZE.LEAD_ACTIVITIES_RAW;

-- The dictionary and user payloads repeat byte-for-byte across load days:
-- 20,677 user rows carry only 682 distinct payloads, and all 31 dictionary
-- rows are identical. Hash-dedup before the regex pass runs, or the
-- extraction does 30x the work for the same result.

CREATE OR REPLACE TRANSIENT TABLE CUSTOM_ACTIVITIES_TRANSIENT AS
SELECT JSON_OBJECT, INSERT_DATE
FROM BRONZE.CUSTOM_ACTIVITIES_RAW
QUALIFY ROW_NUMBER() OVER (
          PARTITION BY MD5(TO_VARCHAR(JSON_OBJECT))
          ORDER BY INSERT_DATE DESC
        ) = 1;

CREATE OR REPLACE TRANSIENT TABLE CLOSE_CRM_USERS_TRANSIENT AS
SELECT JSON_OBJECT, INSERT_DATE
FROM BRONZE.CLOSE_CRM_USERS_RAW
QUALIFY ROW_NUMBER() OVER (
          PARTITION BY MD5(TO_VARCHAR(JSON_OBJECT))
          ORDER BY INSERT_DATE DESC
        ) = 1;


-- ---------------------------------------------------------------------
-- 2. TARGET TABLES. IF NOT EXISTS: these hold merged history.
-- ---------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS LEAD_ACTIVITIES_PROCESSED (
  ACTIVITY_ID        STRING,
  LEAD_ID            STRING,
  CONTACT_ID         STRING,
  USER_ID            STRING,
  TYPE               STRING,
  TEXT               STRING,
  CREATED_BY_NAME    STRING,
  UPDATED_BY_NAME    STRING,
  ATTENDEES          VARIANT,
  CUSTOM_ACTIVITY_ID STRING,
  MEETING_STARTS_AT  TIMESTAMP_NTZ,
  MEETING_END_AT     TIMESTAMP_NTZ,
  MEETING_STATUS     STRING,
  ACTIVITY_AT        TIMESTAMP_NTZ,
  DATE_CREATED       TIMESTAMP_NTZ,
  DATE_UPDATED       TIMESTAMP_NTZ,
  CREATED_BY_USER    STRING,
  UPDATED_BY_USER    STRING,
  INSERT_DATE        TIMESTAMP_NTZ,
  UPDATE_DATE        TIMESTAMP_NTZ,
  MD5_HASH           STRING
);

CREATE TABLE IF NOT EXISTS CUSTOM_ACTIVITIES (
  CUSTOM_ACTIVITY_ID           STRING,
  CUSTOM_ACTIVITY_NAME         STRING,
  CUSTOM_ACTIVITY_OUTCOME_ID   STRING,
  CUSTOM_ACTIVITY_OUTCOME_NAME STRING,
  MD5_HASH                     STRING,
  INSERT_DATE                  TIMESTAMP_NTZ,
  UPDATE_DATE                  TIMESTAMP_NTZ
);

-- SOURCE_DATE_UPDATED is declared here, not bolted on by a later ALTER.
-- The merge below orders on it, so a fresh build would fail without it.
CREATE TABLE IF NOT EXISTS CLOSE_CRM_USERS_PROCESSED (
  USER_ID             STRING,
  EMAIL               STRING,
  FIRST_NAME          STRING,
  LAST_NAME           STRING,
  DISPLAY_NAME        STRING,
  SOURCE_DATE_UPDATED STRING,
  INSERT_DATE         TIMESTAMP_NTZ,
  UPDATE_DATE         TIMESTAMP_NTZ
);

CREATE TABLE IF NOT EXISTS LEAD_ACTIVITIES_EMAIL (
  LEAD_ID          STRING,
  ACTIVITY_AT      TIMESTAMP_NTZ,
  ATTACHMENTS_JSON VARIANT,
  BODY_TEXT        STRING,
  DATE_CREATED     TIMESTAMP_NTZ,
  DATE_UPDATED     TIMESTAMP_NTZ,
  DIRECTION        STRING,
  ENVELOPE_JSON    VARIANT,
  SENDER_JSON      VARIANT,
  ACTIVITY_ID      STRING,
  OPENS_JSON       VARIANT,
  SENDER           STRING,
  STATUS           STRING,
  SUBJECT          STRING,
  JSON_PAYLOAD     VARIANT,
  USER_ID          STRING,
  USER_NAME        STRING,
  TEMPLATE_ID      STRING,
  TEMPLATE_NAME    STRING,
  DATE_SENT        TIMESTAMP_NTZ,
  HAS_REPLY        BOOLEAN,
  INSERT_DATE      TIMESTAMP_NTZ
);

CREATE TABLE IF NOT EXISTS CUSTOM_ACTIVITIES_ALL_LEADS_DETAILS (
  LEAD_ID            STRING,
  ACTIVITY_ID        STRING,
  ACTIVITY_AT        TIMESTAMP_NTZ,
  WRAPPED_ACTIVITIES VARIANT,
  INSERT_DATE        TIMESTAMP_NTZ,
  UPDATE_DATE        TIMESTAMP_NTZ,
  MD5_HASH           STRING
);


-- ---------------------------------------------------------------------
-- 3. EXTRACTION VIEWS over the malformed payloads.
--
--    Both the dictionary and the user payloads are stringified JSON with
--    every double quote replaced by a single quote. The swap is lossy, so
--    no parser is provably correct. These extract named fields by anchored
--    regex instead, relying on the keys being in alphabetical order inside
--    each record. Snowflake's regex is POSIX ERE: no lazy quantifiers and
--    no non-capturing groups, hence ([^']*('[^,][^']*)*) to span an
--    in-word apostrophe without swallowing the record separator.
-- ---------------------------------------------------------------------

CREATE OR REPLACE VIEW CUSTOM_ACTIVITY_PAIRS_EXTRACT AS
WITH chunks AS (
  SELECT rec.value::STRING AS chunk
  FROM CUSTOM_ACTIVITIES_TRANSIENT,
       LATERAL SPLIT_TO_TABLE(JSON_OBJECT::STRING, $$, { 'api_create_only': $$) rec
),
typed AS (
  SELECT chunk,
         REGEXP_SUBSTR(chunk,
           $$'id': '(actitype_[^']+)'$$, 1,1,'e',1)                      AS activity_type_id,
         REGEXP_SUBSTR(chunk,
           $$'is_archived': [a-z]+, 'name': '([^']*('[^,][^']*)*)', 'organization_id'$$,
           1,1,'e',1)                                                     AS activity_type_name,
         REGEXP_SUBSTR_ALL(chunk,
           $$'id': '(cf_[^']+)', 'is_shared': [a-z]+, 'name': '([^']*('[^,][^']*)*)', 'referenced$$,
           1,1,'e',1)                                                     AS field_ids,
         REGEXP_SUBSTR_ALL(chunk,
           $$'id': '(cf_[^']+)', 'is_shared': [a-z]+, 'name': '([^']*('[^,][^']*)*)', 'referenced$$,
           1,1,'e',2)                                                     AS field_names
  FROM chunks
)
SELECT activity_type_id               AS CUSTOM_ACTIVITY_ID,
       activity_type_name             AS CUSTOM_ACTIVITY_NAME,
       pos.value::STRING              AS CUSTOM_ACTIVITY_OUTCOME_ID,
       field_names[pos.index]::STRING AS CUSTOM_ACTIVITY_OUTCOME_NAME
FROM typed, LATERAL FLATTEN(input => field_ids) pos;

CREATE OR REPLACE VIEW CLOSE_CRM_USERS_EXTRACT AS
WITH matches AS (
  SELECT
    REGEXP_SUBSTR_ALL(JSON_OBJECT::STRING,
      $$'id': '(user_[^']+)', 'image'$$,                     1,1,'e',1) AS user_ids,
    REGEXP_SUBSTR_ALL(JSON_OBJECT::STRING,
      $$'date_updated': ([^,]*), 'email'$$,                  1,1,'e',1) AS updated_ats,
    REGEXP_SUBSTR_ALL(JSON_OBJECT::STRING,
      $$'email': '([^']*)', 'email_verified_at'$$,           1,1,'e',1) AS emails,
    REGEXP_SUBSTR_ALL(JSON_OBJECT::STRING,
      $$'first_name': ([^,]*), 'google_profile_image_url'$$, 1,1,'e',1) AS first_names,
    REGEXP_SUBSTR_ALL(JSON_OBJECT::STRING,
      $$'last_name': ([^,]*), 'last_used_timezone'$$,        1,1,'e',1) AS last_names
  FROM CLOSE_CRM_USERS_TRANSIENT
),
zipped AS (
  SELECT match_pos.value::STRING              AS user_id,
         updated_ats[match_pos.index]::STRING AS updated_raw,
         emails[match_pos.index]::STRING      AS email_raw,
         first_names[match_pos.index]::STRING AS first_raw,
         last_names[match_pos.index]::STRING  AS last_raw
  FROM matches, LATERAL FLATTEN(input => user_ids) match_pos
)
SELECT user_id                                                             AS USER_ID,
       CASE WHEN updated_raw LIKE '''%''' THEN TRIM(updated_raw, '''') END AS DATE_UPDATED,
       email_raw                                                           AS EMAIL,
       CASE WHEN first_raw   LIKE '''%''' THEN TRIM(first_raw,   '''') END AS FIRST_NAME,
       CASE WHEN last_raw    LIKE '''%''' THEN TRIM(last_raw,    '''') END AS LAST_NAME
FROM zipped;

CREATE OR REPLACE TRANSIENT TABLE CLOSE_CRM_USERS_PARSED_TRANSIENT AS
SELECT * FROM CLOSE_CRM_USERS_EXTRACT;


-- ---------------------------------------------------------------------
-- 4. ACTIVITIES MERGE.
--    Keyed on (LEAD_ID, ACTIVITY_ID) per the brief and SME review. An
--    activity can move between leads, so activity id alone is not unique:
--    346 such pairs measured across 31 load days. EQUAL_NULL rather than
--    = on LEAD_ID so a null never fails to match and re-inserts each run.
-- ---------------------------------------------------------------------

MERGE INTO LEAD_ACTIVITIES_PROCESSED t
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
    FROM LEAD_ACTIVITIES_PROCESSED_TRANSIENT x,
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


-- ---------------------------------------------------------------------
-- 5. DICTIONARY MERGE. Keyed on activity id + field id, never on name:
--    names are not unique, Closer has four ids and Notes has five.
-- ---------------------------------------------------------------------

MERGE INTO CUSTOM_ACTIVITIES target
USING (
  SELECT CUSTOM_ACTIVITY_ID, CUSTOM_ACTIVITY_NAME,
         CUSTOM_ACTIVITY_OUTCOME_ID, CUSTOM_ACTIVITY_OUTCOME_NAME,
         MD5(COALESCE(CUSTOM_ACTIVITY_NAME, '')          || CHAR(31) ||
             COALESCE(CUSTOM_ACTIVITY_OUTCOME_NAME, '')) AS MD5_HASH
  FROM CUSTOM_ACTIVITY_PAIRS_EXTRACT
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


-- ---------------------------------------------------------------------
-- 6. USERS MERGE. Newest snapshot per user wins, by the user record's own
--    date_updated. Activity payloads carry hashed names, so every display
--    name in the reports resolves through this table.
-- ---------------------------------------------------------------------

MERGE INTO CLOSE_CRM_USERS_PROCESSED target
USING (
  SELECT USER_ID, EMAIL, FIRST_NAME, LAST_NAME, DATE_UPDATED,
         COALESCE(
           NULLIF(TRIM(COALESCE(FIRST_NAME,'') || ' ' || COALESCE(LAST_NAME,'')), ''),
           EMAIL
         ) AS DISPLAY_NAME
  FROM CLOSE_CRM_USERS_PARSED_TRANSIENT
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


-- ---------------------------------------------------------------------
-- 7. EMAIL BRANCH.
-- ---------------------------------------------------------------------

MERGE INTO LEAD_ACTIVITIES_EMAIL target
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
  FROM LEAD_ACTIVITIES_PROCESSED_TRANSIENT t,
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


-- ---------------------------------------------------------------------
-- 8. CUSTOM ACTIVITY DETAILS.
--    The inner QUALIFY is load-bearing. The same activity appears in every
--    daily snapshot that still contains it, roughly seven times across 31
--    loads, and OBJECT_AGG refuses to bundle a repeated key. Dedup to one
--    row per (lead, activity) before aggregating.
-- ---------------------------------------------------------------------

MERGE INTO CUSTOM_ACTIVITIES_ALL_LEADS_DETAILS target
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
      FROM LEAD_ACTIVITIES_PROCESSED_TRANSIENT t,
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


-- ---------------------------------------------------------------------
-- 9. SUMMARY. The single table every Gold view reads. Rebuilt whole, so
--    CREATE OR REPLACE is correct: it is derived, not a record of history.
--    This is where cf_dhJR4N7... becomes "Strategy Call Outcome" and
--    user_bC0YC1M3... becomes a person's name.
-- ---------------------------------------------------------------------

CREATE OR REPLACE TABLE LEADS_ACTIVITIES_SUMMARY AS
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
  FROM LEAD_ACTIVITIES_PROCESSED act
  LEFT JOIN CUSTOM_ACTIVITIES_ALL_LEADS_DETAILS det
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
LEFT JOIN CUSTOM_ACTIVITIES dict
       ON dict.CUSTOM_ACTIVITY_ID         = e.CUSTOM_ACTIVITY_ID
      AND dict.CUSTOM_ACTIVITY_OUTCOME_ID = REPLACE(e.CUSTOM_KEY, 'custom.', '')
LEFT JOIN CLOSE_CRM_USERS_PROCESSED usr
       ON usr.USER_ID = e.USER_ID;
