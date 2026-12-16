USE ROLE ACCOUNTADMIN;
USE DATABASE SALES_ANALYTICS;
USE SCHEMA SILVER;
USE WAREHOUSE SALES_WH;

CREATE OR REPLACE TRANSIENT TABLE LEAD_ACTIVITIES_PROCESSED_TRANSIENT (
  JSON_OBJECT VARIANT,
  INSERT_DATE TIMESTAMP_NTZ
);

CREATE OR REPLACE TABLE LEAD_ACTIVITIES_PROCESSED (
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


INSERT INTO LEAD_ACTIVITIES_PROCESSED_TRANSIENT
SELECT JSON_OBJECT, INSERT_DATE FROM BRONZE.LEAD_ACTIVITIES_RAW;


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
  f.value:updated_by::STRING              AS UPDATED_BY_USER
FROM LEAD_ACTIVITIES_PROCESSED_TRANSIENT t,
     LATERAL FLATTEN(input => t.JSON_OBJECT:data) f
LIMIT 20;


SELECT COUNT(*)                           AS flattened,
       COUNT(DISTINCT f.value:id::STRING) AS distinct_activity_ids
FROM LEAD_ACTIVITIES_PROCESSED_TRANSIENT t,
     LATERAL FLATTEN(input => t.JSON_OBJECT:data) f;



MERGE INTO LEAD_ACTIVITIES_PROCESSED t
USING (
  SELECT
    ACTIVITY_ID, LEAD_ID, CONTACT_ID, USER_ID, TYPE, TEXT,
    CREATED_BY_NAME, UPDATED_BY_NAME, ATTENDEES, CUSTOM_ACTIVITY_ID,
    MEETING_STARTS_AT, MEETING_END_AT, MEETING_STATUS,
    ACTIVITY_AT, DATE_CREATED, DATE_UPDATED,
    CREATED_BY_USER, UPDATED_BY_USER,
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
      f.value:updated_by::STRING              AS UPDATED_BY_USER
    FROM LEAD_ACTIVITIES_PROCESSED_TRANSIENT x,
         LATERAL FLATTEN(input => x.JSON_OBJECT:data) f
  )
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY ACTIVITY_ID
    ORDER BY ACTIVITY_AT DESC NULLS LAST, DATE_UPDATED DESC NULLS LAST
  ) = 1
) s
ON t.ACTIVITY_ID = s.ACTIVITY_ID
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


SELECT COUNT(*) AS n, COUNT(DISTINCT ACTIVITY_ID) AS ids FROM LEAD_ACTIVITIES_PROCESSED;

SELECT TYPE, COUNT(*) AS n, COUNT(MEETING_STATUS) AS with_status
FROM LEAD_ACTIVITIES_PROCESSED
GROUP BY TYPE ORDER BY n DESC;


-- UDF
DROP FUNCTION IF EXISTS PARSE_PY_LITERAL(STRING);

SET CF  = $$'id': '(cf_[^']+)', 'is_shared': [a-z]+, 'name': '([^']*('[^,][^']*)*)', 'referenced$$;
SET ACT = $$'id': '(actitype_[^']+)', 'is_archived': [a-z]+, 'name': '([^']*('[^,][^']*)*)', 'organization_id'$$;

SELECT
  ARRAY_SIZE(REGEXP_SUBSTR_ALL(JSON_OBJECT::STRING, $CF, 1,1,'es',1)) AS cf_ids,
  REGEXP_COUNT(JSON_OBJECT::STRING, $$'id': 'cf_$$)                   AS cf_expected,
  ARRAY_SIZE(REGEXP_SUBSTR_ALL(JSON_OBJECT::STRING, $ACT,1,1,'es',1)) AS act_ids,
  REGEXP_COUNT(JSON_OBJECT::STRING, $$'id': 'actitype_$$)             AS act_expected
FROM BRONZE.CUSTOM_ACTIVITIES_RAW;

WITH activity_type_matches AS (
  SELECT REGEXP_SUBSTR_ALL(JSON_OBJECT::STRING, $ACT,1,1,'e',1) AS type_ids,
         REGEXP_SUBSTR_ALL(JSON_OBJECT::STRING, $ACT,1,1,'e',2) AS type_names
  FROM BRONZE.CUSTOM_ACTIVITIES_RAW
)
SELECT match_pos.index                        AS ordinal,
       match_pos.value::STRING                AS activity_type_id,
       type_names[match_pos.index]::STRING    AS activity_type_name
FROM activity_type_matches,
     LATERAL FLATTEN(input => type_ids) match_pos
ORDER BY ordinal;

SELECT SUBSTR(JSON_OBJECT::STRING,
              REGEXP_INSTR(JSON_OBJECT::STRING, 'Lead Fi') - 100, 220) AS context
FROM BRONZE.CUSTOM_ACTIVITIES_RAW;






CREATE OR REPLACE TRANSIENT TABLE CUSTOM_ACTIVITIES_TRANSIENT (
  JSON_OBJECT VARIANT,
  INSERT_DATE TIMESTAMP_NTZ
);

CREATE OR REPLACE TABLE CUSTOM_ACTIVITY_TYPES (
  ACTIVITY_TYPE_ID   STRING,
  ACTIVITY_TYPE_NAME STRING,
  INSERT_DATE        TIMESTAMP_NTZ,
  UPDATE_DATE        TIMESTAMP_NTZ
);

CREATE OR REPLACE TABLE CUSTOM_ACTIVITY_FIELDS (
  FIELD_ID    STRING,
  FIELD_NAME  STRING,
  INSERT_DATE TIMESTAMP_NTZ,
  UPDATE_DATE TIMESTAMP_NTZ
);


CREATE OR REPLACE VIEW CUSTOM_ACTIVITY_TYPES_EXTRACT AS
WITH matches AS (
  SELECT REGEXP_SUBSTR_ALL(JSON_OBJECT::STRING,
           $$'id': '(actitype_[^']+)', 'is_archived': [a-z]+, 'name': '([^']*('[^,][^']*)*)', 'organization_id'$$,
           1,1,'e',1) AS type_ids,
         REGEXP_SUBSTR_ALL(JSON_OBJECT::STRING,
           $$'id': '(actitype_[^']+)', 'is_archived': [a-z]+, 'name': '([^']*('[^,][^']*)*)', 'organization_id'$$,
           1,1,'e',2) AS type_names
  FROM CUSTOM_ACTIVITIES_TRANSIENT
)
SELECT match_pos.value::STRING              AS ACTIVITY_TYPE_ID,
       type_names[match_pos.index]::STRING  AS ACTIVITY_TYPE_NAME
FROM matches, LATERAL FLATTEN(input => type_ids) match_pos;


CREATE OR REPLACE VIEW CUSTOM_ACTIVITY_FIELDS_EXTRACT AS
WITH matches AS (
  SELECT REGEXP_SUBSTR_ALL(JSON_OBJECT::STRING,
           $$'id': '(cf_[^']+)', 'is_shared': [a-z]+, 'name': '([^']*('[^,][^']*)*)', 'referenced$$,
           1,1,'e',1) AS field_ids,
         REGEXP_SUBSTR_ALL(JSON_OBJECT::STRING,
           $$'id': '(cf_[^']+)', 'is_shared': [a-z]+, 'name': '([^']*('[^,][^']*)*)', 'referenced$$,
           1,1,'e',2) AS field_names
  FROM CUSTOM_ACTIVITIES_TRANSIENT
)
SELECT match_pos.value::STRING              AS FIELD_ID,
       field_names[match_pos.index]::STRING AS FIELD_NAME
FROM matches, LATERAL FLATTEN(input => field_ids) match_pos;


INSERT INTO CUSTOM_ACTIVITIES_TRANSIENT
SELECT JSON_OBJECT, INSERT_DATE FROM BRONZE.CUSTOM_ACTIVITIES_RAW;

--check before merge to see if safe
SELECT 'types'  AS extract, COUNT(*) AS n, COUNT(DISTINCT ACTIVITY_TYPE_ID) AS distinct_ids,
       COUNT(DISTINCT ACTIVITY_TYPE_NAME) AS distinct_names
FROM CUSTOM_ACTIVITY_TYPES_EXTRACT
UNION ALL
SELECT 'fields', COUNT(*), COUNT(DISTINCT FIELD_ID), COUNT(DISTINCT FIELD_NAME)
FROM CUSTOM_ACTIVITY_FIELDS_EXTRACT;


--Merge
MERGE INTO CUSTOM_ACTIVITY_TYPES target
USING (
  SELECT ACTIVITY_TYPE_ID, ACTIVITY_TYPE_NAME
  FROM CUSTOM_ACTIVITY_TYPES_EXTRACT
  QUALIFY ROW_NUMBER() OVER (PARTITION BY ACTIVITY_TYPE_ID ORDER BY ACTIVITY_TYPE_NAME) = 1
) source
ON target.ACTIVITY_TYPE_ID = source.ACTIVITY_TYPE_ID
WHEN MATCHED AND target.ACTIVITY_TYPE_NAME IS DISTINCT FROM source.ACTIVITY_TYPE_NAME THEN UPDATE SET
  target.ACTIVITY_TYPE_NAME = source.ACTIVITY_TYPE_NAME,
  target.UPDATE_DATE        = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT (ACTIVITY_TYPE_ID, ACTIVITY_TYPE_NAME, INSERT_DATE, UPDATE_DATE)
VALUES (source.ACTIVITY_TYPE_ID, source.ACTIVITY_TYPE_NAME, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP());


MERGE INTO CUSTOM_ACTIVITY_FIELDS target
USING (
  SELECT FIELD_ID, FIELD_NAME
  FROM CUSTOM_ACTIVITY_FIELDS_EXTRACT
  QUALIFY ROW_NUMBER() OVER (PARTITION BY FIELD_ID ORDER BY FIELD_NAME) = 1
) source
ON target.FIELD_ID = source.FIELD_ID
WHEN MATCHED AND target.FIELD_NAME IS DISTINCT FROM source.FIELD_NAME THEN UPDATE SET
  target.FIELD_NAME  = source.FIELD_NAME,
  target.UPDATE_DATE = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT (FIELD_ID, FIELD_NAME, INSERT_DATE, UPDATE_DATE)
VALUES (source.FIELD_ID, source.FIELD_NAME, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP());


-- names attached to ids
SELECT FIELD_NAME, COUNT(*) AS field_ids
FROM CUSTOM_ACTIVITY_FIELDS
GROUP BY FIELD_NAME
HAVING COUNT(*) > 1
ORDER BY field_ids DESC, FIELD_NAME;


--
--building 2nd and 3rd bronze branches--
SELECT SUBSTR(JSON_OBJECT::STRING, 1, 900) AS head
FROM BRONZE.CLOSE_CRM_USERS_RAW
LIMIT 1;

SELECT COUNT(*)                                                AS bronze_rows,
       MIN(LENGTH(JSON_OBJECT::STRING))                         AS min_chars,
       MAX(LENGTH(JSON_OBJECT::STRING))                         AS max_chars,
       SUM(REGEXP_COUNT(JSON_OBJECT::STRING, $$'id': 'user_$$)) AS total_user_ids
FROM BRONZE.CLOSE_CRM_USERS_RAW;


SELECT SUM(REGEXP_COUNT(JSON_OBJECT::STRING, $$'first_name': null$$))     AS first_name_null,
       SUM(REGEXP_COUNT(JSON_OBJECT::STRING, $$'first_name': '$$))        AS first_name_set,
       SUM(REGEXP_COUNT(JSON_OBJECT::STRING, $$'last_name': null$$))      AS last_name_null,
       SUM(REGEXP_COUNT(JSON_OBJECT::STRING, $$'last_name': '$$))         AS last_name_set,
       SUM(REGEXP_COUNT(JSON_OBJECT::STRING, $$'email': '$$))             AS email_set,
       SUM(REGEXP_COUNT(JSON_OBJECT::STRING, $$'organizations': \[ 'orga_$$)) AS in_an_org,
       SUM(REGEXP_COUNT(JSON_OBJECT::STRING, $$'organizations': \[\]$$))      AS no_org
FROM BRONZE.CLOSE_CRM_USERS_RAW;



CREATE OR REPLACE TRANSIENT TABLE CLOSE_CRM_USERS_TRANSIENT (
  JSON_OBJECT VARIANT,
  INSERT_DATE TIMESTAMP_NTZ
);

CREATE OR REPLACE TABLE CLOSE_CRM_USERS_PROCESSED (
  USER_ID      STRING,
  EMAIL        STRING,
  FIRST_NAME   STRING,
  LAST_NAME    STRING,
  DISPLAY_NAME STRING,
  INSERT_DATE  TIMESTAMP_NTZ,
  UPDATE_DATE  TIMESTAMP_NTZ
);

CREATE OR REPLACE VIEW CLOSE_CRM_USERS_EXTRACT AS
WITH matches AS (
  SELECT
    REGEXP_SUBSTR_ALL(JSON_OBJECT::STRING,
      $$'id': '(user_[^']+)', 'image'$$,                              1,1,'e',1) AS user_ids,
    REGEXP_SUBSTR_ALL(JSON_OBJECT::STRING,
      $$'email': '([^']*)', 'email_verified_at'$$,                    1,1,'e',1) AS emails,
    REGEXP_SUBSTR_ALL(JSON_OBJECT::STRING,
      $$'first_name': ([^,]*), 'google_profile_image_url'$$,          1,1,'e',1) AS first_names,
    REGEXP_SUBSTR_ALL(JSON_OBJECT::STRING,
      $$'last_name': ([^,]*), 'last_used_timezone'$$,                 1,1,'e',1) AS last_names
  FROM CLOSE_CRM_USERS_TRANSIENT
),
zipped AS (
  SELECT match_pos.value::STRING              AS user_id,
         emails[match_pos.index]::STRING      AS email_raw,
         first_names[match_pos.index]::STRING AS first_raw,
         last_names[match_pos.index]::STRING  AS last_raw
  FROM matches, LATERAL FLATTEN(input => user_ids) match_pos
)
SELECT user_id                                                        AS USER_ID,
       email_raw                                                      AS EMAIL,
       CASE WHEN first_raw LIKE '''%''' THEN TRIM(first_raw, '''') END AS FIRST_NAME,
       CASE WHEN last_raw  LIKE '''%''' THEN TRIM(last_raw,  '''') END AS LAST_NAME
FROM zipped;

INSERT INTO CLOSE_CRM_USERS_TRANSIENT
SELECT JSON_OBJECT, INSERT_DATE FROM BRONZE.CLOSE_CRM_USERS_RAW;


SELECT COUNT(*)                AS n,
       COUNT(DISTINCT USER_ID) AS distinct_users,
       COUNT(EMAIL)            AS with_email,
       COUNT(FIRST_NAME)       AS with_first,
       COUNT(LAST_NAME)        AS with_last
FROM CLOSE_CRM_USERS_EXTRACT;

CREATE OR REPLACE TRANSIENT TABLE CLOSE_CRM_USERS_PARSED_TRANSIENT AS
SELECT * FROM CLOSE_CRM_USERS_EXTRACT;

SELECT COUNT(*) AS users_with_conflicting_attributes
FROM (
  SELECT USER_ID
  FROM CLOSE_CRM_USERS_PARSED_TRANSIENT
  GROUP BY USER_ID
  HAVING COUNT(DISTINCT COALESCE(EMAIL,'') || '|' || COALESCE(FIRST_NAME,'') || '|' ||
                        COALESCE(LAST_NAME,'')) > 1
);


MERGE INTO CLOSE_CRM_USERS_PROCESSED target
USING (
  SELECT USER_ID, EMAIL, FIRST_NAME, LAST_NAME,
         COALESCE(
           NULLIF(TRIM(COALESCE(FIRST_NAME,'') || ' ' || COALESCE(LAST_NAME,'')), ''),
           EMAIL
         ) AS DISPLAY_NAME
  FROM CLOSE_CRM_USERS_PARSED_TRANSIENT
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY USER_ID
    ORDER BY FIRST_NAME NULLS LAST, LAST_NAME NULLS LAST, EMAIL
  ) = 1
) source
ON target.USER_ID = source.USER_ID
WHEN MATCHED AND (
     target.EMAIL      IS DISTINCT FROM source.EMAIL
  OR target.FIRST_NAME IS DISTINCT FROM source.FIRST_NAME
  OR target.LAST_NAME  IS DISTINCT FROM source.LAST_NAME
) THEN UPDATE SET
  target.EMAIL        = source.EMAIL,
  target.FIRST_NAME   = source.FIRST_NAME,
  target.LAST_NAME    = source.LAST_NAME,
  target.DISPLAY_NAME = source.DISPLAY_NAME,
  target.UPDATE_DATE  = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT
  (USER_ID, EMAIL, FIRST_NAME, LAST_NAME, DISPLAY_NAME, INSERT_DATE, UPDATE_DATE)
VALUES
  (source.USER_ID, source.EMAIL, source.FIRST_NAME, source.LAST_NAME, source.DISPLAY_NAME,
   CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP());



SELECT act.TYPE, usr.DISPLAY_NAME, COUNT(*) AS n
FROM LEAD_ACTIVITIES_PROCESSED act
JOIN CLOSE_CRM_USERS_PROCESSED usr ON usr.USER_ID = act.USER_ID
GROUP BY 1, 2
ORDER BY n DESC
LIMIT 20;


SELECT USER_ID,
       COUNT(*)                   AS occurrences,
       COUNT(DISTINCT EMAIL)      AS distinct_emails,
       COUNT(DISTINCT FIRST_NAME) AS distinct_first,
       COUNT(DISTINCT LAST_NAME)  AS distinct_last,
       COUNT(FIRST_NAME)          AS first_populated,
       COUNT(*) - COUNT(FIRST_NAME) AS first_null
FROM CLOSE_CRM_USERS_PARSED_TRANSIENT
GROUP BY USER_ID
HAVING COUNT(DISTINCT COALESCE(EMAIL,'') || '|' || COALESCE(FIRST_NAME,'') || '|' ||
                      COALESCE(LAST_NAME,'')) > 1
ORDER BY occurrences DESC
LIMIT 20;


WITH per_user AS (
  SELECT USER_ID,
         COUNT(DISTINCT EMAIL)        AS emails,
         COUNT(DISTINCT FIRST_NAME)   AS firsts,
         COUNT(DISTINCT LAST_NAME)    AS lasts,
         COUNT(*) - COUNT(FIRST_NAME) AS null_names
  FROM CLOSE_CRM_USERS_PARSED_TRANSIENT
  GROUP BY USER_ID
)
SELECT COUNT(*)                                                           AS users,
       SUM(IFF(emails > 1, 1, 0))                                         AS conflicting_email,
       SUM(IFF(firsts > 1, 1, 0))                                         AS conflicting_first,
       SUM(IFF(lasts  > 1, 1, 0))                                         AS conflicting_last,
       SUM(IFF(emails <= 1 AND firsts <= 1 AND lasts <= 1
               AND null_names > 0, 1, 0))                                 AS only_null_variation
FROM per_user;


---- checking users by date_updated
USE ROLE ACCOUNTADMIN;
USE DATABASE SALES_ANALYTICS;
USE SCHEMA SILVER;
USE WAREHOUSE SALES_WH;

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

SELECT COUNT(*)                AS n,
       COUNT(DISTINCT USER_ID) AS distinct_users,
       COUNT(DATE_UPDATED)     AS with_updated,
       COUNT(EMAIL)            AS with_email,
       COUNT(FIRST_NAME)       AS with_first,
       COUNT(LAST_NAME)        AS with_last
FROM CLOSE_CRM_USERS_PARSED_TRANSIENT;

SELECT FIRST_NAME, LAST_NAME, EMAIL,
       MIN(DATE_UPDATED) AS oldest,
       MAX(DATE_UPDATED) AS newest,
       COUNT(*)          AS snapshots
FROM CLOSE_CRM_USERS_PARSED_TRANSIENT
WHERE USER_ID = 'user_sqoRpemmVPEszrSIwCnf3WNVqPFoXARdpj4RwsK5VGQ'
GROUP BY 1, 2, 3
ORDER BY newest DESC;


--add lineage column, remerges with newest rule, runs the join coverage number that's still oustanding
USE ROLE ACCOUNTADMIN;
USE DATABASE SALES_ANALYTICS;
USE SCHEMA SILVER;
USE WAREHOUSE SALES_WH;

ALTER TABLE CLOSE_CRM_USERS_PROCESSED
  ADD COLUMN IF NOT EXISTS SOURCE_DATE_UPDATED STRING;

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

SELECT USER_ID, DISPLAY_NAME, EMAIL, SOURCE_DATE_UPDATED
FROM CLOSE_CRM_USERS_PROCESSED
WHERE USER_ID IN (
  'user_sqoRpemmVPEszrSIwCnf3WNVqPFoXARdpj4RwsK5VGQ',
  'user_6CWgs9dqqyz0a6fOfQnJzfclnAizCva7nOzsiCz80bG',
  'user_907WGOEJQedHKFjCojGsTpUVe8YUK26U8HKGV72CiRu'
);

SELECT COUNT(*)                      AS activities,
       COUNT(usr.USER_ID)            AS joined,
       COUNT(*) - COUNT(usr.USER_ID) AS unjoined
FROM LEAD_ACTIVITIES_PROCESSED act
LEFT JOIN CLOSE_CRM_USERS_PROCESSED usr ON usr.USER_ID = act.USER_ID;


--join coverage
USE ROLE ACCOUNTADMIN;
USE DATABASE SALES_ANALYTICS;
USE SCHEMA SILVER;
USE WAREHOUSE SALES_WH;

SELECT act.TYPE,
       COUNT(*)                                 AS unjoined,
       SUM(IFF(act.USER_ID IS NULL, 1, 0))      AS null_user_id,
       COUNT(DISTINCT act.USER_ID)              AS distinct_missing_ids
FROM LEAD_ACTIVITIES_PROCESSED act
LEFT JOIN CLOSE_CRM_USERS_PROCESSED usr ON usr.USER_ID = act.USER_ID
WHERE usr.USER_ID IS NULL
GROUP BY 1
ORDER BY unjoined DESC;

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








USE ROLE ACCOUNTADMIN;
USE DATABASE SALES_ANALYTICS;
USE SCHEMA SILVER;
USE WAREHOUSE SALES_WH;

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

SELECT COUNT(*)                                   AS pairs,
       COUNT(DISTINCT CUSTOM_ACTIVITY_ID)         AS activity_types,
       COUNT(DISTINCT CUSTOM_ACTIVITY_OUTCOME_ID) AS distinct_fields,
       COUNT(CUSTOM_ACTIVITY_NAME)                AS with_type_name,
       COUNT(CUSTOM_ACTIVITY_OUTCOME_NAME)        AS with_field_name
FROM CUSTOM_ACTIVITY_PAIRS_EXTRACT;

SELECT CUSTOM_ACTIVITY_NAME, CUSTOM_ACTIVITY_OUTCOME_NAME
FROM CUSTOM_ACTIVITY_PAIRS_EXTRACT
WHERE CUSTOM_ACTIVITY_OUTCOME_NAME IN ('Closer', 'Notes')
ORDER BY CUSTOM_ACTIVITY_OUTCOME_NAME, CUSTOM_ACTIVITY_NAME;



DROP TABLE IF EXISTS CUSTOM_ACTIVITY_TYPES;
DROP TABLE IF EXISTS CUSTOM_ACTIVITY_FIELDS;
DROP VIEW  IF EXISTS CUSTOM_ACTIVITY_TYPES_EXTRACT;
DROP VIEW  IF EXISTS CUSTOM_ACTIVITY_FIELDS_EXTRACT;

CREATE OR REPLACE TABLE CUSTOM_ACTIVITIES (
  CUSTOM_ACTIVITY_ID           STRING,
  CUSTOM_ACTIVITY_NAME         STRING,
  CUSTOM_ACTIVITY_OUTCOME_ID   STRING,
  CUSTOM_ACTIVITY_OUTCOME_NAME STRING,
  MD5_HASH                     STRING,
  INSERT_DATE                  TIMESTAMP_NTZ,
  UPDATE_DATE                  TIMESTAMP_NTZ
);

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

SELECT COUNT(*)                                                             AS rows_loaded,
       COUNT(DISTINCT CUSTOM_ACTIVITY_ID || '|' || CUSTOM_ACTIVITY_OUTCOME_ID) AS distinct_pairs
FROM CUSTOM_ACTIVITIES;

WITH emails AS (
  SELECT f.value AS activity
  FROM LEAD_ACTIVITIES_PROCESSED_TRANSIENT t,
       LATERAL FLATTEN(input => t.JSON_OBJECT:data) f
  WHERE f.value:_type::STRING = 'Email'
)
SELECT kv.key                                  AS json_key,
       COUNT(*)                                AS occurrences,
       SUM(IFF(IS_NULL_VALUE(kv.value), 1, 0)) AS json_nulls,
       MAX(TYPEOF(kv.value))                   AS value_type
FROM emails, LATERAL FLATTEN(input => activity) kv
GROUP BY 1
ORDER BY 1;



--
USE ROLE ACCOUNTADMIN;
USE DATABASE SALES_ANALYTICS;
USE SCHEMA SILVER;
USE WAREHOUSE SALES_WH;

SELECT f.value:envelope AS envelope_sample
FROM LEAD_ACTIVITIES_PROCESSED_TRANSIENT t,
     LATERAL FLATTEN(input => t.JSON_OBJECT:data) f
WHERE f.value:_type::STRING = 'Email'
LIMIT 1;

CREATE OR REPLACE TABLE LEAD_ACTIVITIES_EMAIL (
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

SELECT COUNT(*)                   AS emails,
       COUNT(DISTINCT ACTIVITY_ID) AS ids,
       COUNT(BODY_TEXT)           AS with_body,
       COUNT(SENDER_JSON)         AS with_sender_json,
       SUM(IFF(HAS_REPLY, 1, 0))  AS replied
FROM LEAD_ACTIVITIES_EMAIL;

SELECT DIRECTION, STATUS, COUNT(*) AS n
FROM LEAD_ACTIVITIES_EMAIL
GROUP BY 1, 2
ORDER BY n DESC;


--CUSTOM_ACTIVITIES_ALL_LEADS_DETAILS
USE ROLE ACCOUNTADMIN;
USE DATABASE SALES_ANALYTICS;
USE SCHEMA SILVER;
USE WAREHOUSE SALES_WH;

WITH acts AS (
  SELECT f.value AS activity
  FROM LEAD_ACTIVITIES_PROCESSED_TRANSIENT t,
       LATERAL FLATTEN(input => t.JSON_OBJECT:data) f
)
SELECT activity:_type::STRING              AS type,
       COUNT(DISTINCT activity:id::STRING) AS activities_with_custom,
       COUNT(*)                            AS custom_key_occurrences,
       COUNT(DISTINCT kv.key)              AS distinct_custom_keys
FROM acts, LATERAL FLATTEN(input => activity) kv
WHERE kv.key LIKE 'custom.%'
GROUP BY 1
ORDER BY 2 DESC;

CREATE OR REPLACE TABLE CUSTOM_ACTIVITIES_ALL_LEADS_DETAILS (
  LEAD_ID            STRING,
  ACTIVITY_ID        STRING,
  ACTIVITY_AT        TIMESTAMP_NTZ,
  WRAPPED_ACTIVITIES VARIANT,
  INSERT_DATE        TIMESTAMP_NTZ,
  UPDATE_DATE        TIMESTAMP_NTZ,
  MD5_HASH           STRING
);

MERGE INTO CUSTOM_ACTIVITIES_ALL_LEADS_DETAILS target
USING (
  SELECT LEAD_ID, ACTIVITY_ID, ACTIVITY_AT, WRAPPED_ACTIVITIES,
         MD5(TO_JSON(WRAPPED_ACTIVITIES)) AS MD5_HASH
  FROM (
    SELECT f.value:lead_id::STRING            AS LEAD_ID,
           f.value:id::STRING                 AS ACTIVITY_ID,
           f.value:activity_at::TIMESTAMP_NTZ AS ACTIVITY_AT,
           OBJECT_AGG(kv.key, kv.value)       AS WRAPPED_ACTIVITIES
    FROM LEAD_ACTIVITIES_PROCESSED_TRANSIENT t,
         LATERAL FLATTEN(input => t.JSON_OBJECT:data) f,
         LATERAL FLATTEN(input => f.value) kv
    WHERE kv.key LIKE 'custom.%'
    GROUP BY 1, 2, 3
  )
) source
ON target.ACTIVITY_ID = source.ACTIVITY_ID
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

SELECT COUNT(*)                                AS rows_loaded,
       COUNT(DISTINCT ACTIVITY_ID)             AS ids,
       AVG(ARRAY_SIZE(OBJECT_KEYS(WRAPPED_ACTIVITIES))) AS avg_custom_fields,
       MAX(ARRAY_SIZE(OBJECT_KEYS(WRAPPED_ACTIVITIES))) AS max_custom_fields
FROM CUSTOM_ACTIVITIES_ALL_LEADS_DETAILS;

SELECT WRAPPED_ACTIVITIES
FROM CUSTOM_ACTIVITIES_ALL_LEADS_DETAILS
LIMIT 1;


--
USE ROLE ACCOUNTADMIN;
USE DATABASE SALES_ANALYTICS;
USE SCHEMA SILVER;
USE WAREHOUSE SALES_WH;

WITH used AS (
  SELECT DISTINCT REPLACE(kv.key, 'custom.', '') AS field_id
  FROM CUSTOM_ACTIVITIES_ALL_LEADS_DETAILS det,
       LATERAL FLATTEN(input => det.WRAPPED_ACTIVITIES) kv
),
defined AS (
  SELECT DISTINCT CUSTOM_ACTIVITY_OUTCOME_ID AS field_id FROM CUSTOM_ACTIVITIES
)
SELECT COUNT(*)                                      AS fields_used_in_data,
       SUM(IFF(defined.field_id IS NULL, 1, 0))      AS missing_from_dictionary
FROM used
LEFT JOIN defined ON defined.field_id = used.field_id;

SELECT act.ACTIVITY_ID, act.LEAD_ID, act.ACTIVITY_AT, act.CUSTOM_ACTIVITY_ID
FROM LEAD_ACTIVITIES_PROCESSED act
LEFT JOIN CUSTOM_ACTIVITIES_ALL_LEADS_DETAILS det ON det.ACTIVITY_ID = act.ACTIVITY_ID
WHERE act.TYPE = 'CustomActivity'
  AND det.ACTIVITY_ID IS NULL;

--
USE ROLE ACCOUNTADMIN;
USE DATABASE SALES_ANALYTICS;
USE SCHEMA SILVER;
USE WAREHOUSE SALES_WH;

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

SELECT COUNT(*)                            AS rows_total,
       COUNT(DISTINCT ACTIVITY_ID)         AS activities,
       COUNT(CUSTOM_ACTIVITY_OUTCOME)      AS with_outcome,
       COUNT(CUSTOM_ACTIVITY_OUTCOME_NAME) AS with_outcome_name,
       COUNT(DEA_INTERNAL_NAME)            AS with_rep
FROM LEADS_ACTIVITIES_SUMMARY;

SELECT CUSTOM_ACTIVITY_OUTCOME AS pipeline_stage, COUNT(*) AS n
FROM LEADS_ACTIVITIES_SUMMARY
WHERE CUSTOM_ACTIVITY_OUTCOME_NAME = 'Pipeline Stage'
GROUP BY 1
ORDER BY n DESC;



--measuring postgress snapshot before writting gold views
USE ROLE ACCOUNTADMIN;
USE DATABASE SALES_ANALYTICS;
USE SCHEMA SILVER;
USE WAREHOUSE SALES_WH;

SELECT CUSTOM_ACTIVITY,
       COUNT(DISTINCT ACTIVITY_ID) AS activities,
       COUNT(DISTINCT LEAD_ID)     AS leads
FROM LEADS_ACTIVITIES_SUMMARY
WHERE CUSTOM_ACTIVITY_ID IN (
  'actitype_38341SWOKRkRHHAqWEqSJu',
  'actitype_4tEv1xumZEk9vYYs7WxYy7',
  'actitype_2VcSfZQX6FeIL8kkxy48C2',
  'actitype_6IrDujYE2WKg9QCFJdpXJk',
  'actitype_3E85vFq3a06LlEzXT2N1kS',
  'actitype_0FNk72Q8eSYX2MVd4A2UFx'
)
GROUP BY 1
ORDER BY activities DESC;

SELECT GET(WRAPPED_ACTIVITIES,
           'custom.cf_dhJR4N7Rm6czuJthYGJP6KqUcuOzi7fqApGI7puWnMo')::STRING AS strategy_call_outcome,
       COUNT(DISTINCT ACTIVITY_ID) AS activities
FROM LEADS_ACTIVITIES_SUMMARY
WHERE CUSTOM_ACTIVITY_ID = 'actitype_2VcSfZQX6FeIL8kkxy48C2'
GROUP BY 1
ORDER BY activities DESC;

SELECT GET(WRAPPED_ACTIVITIES,
           'custom.cf_LGyzSTMPy37y87rDOUmFXlZA42HPSIpbipeT2OsQNHW')::STRING AS offer_presented,
       COUNT(DISTINCT ACTIVITY_ID) AS activities
FROM LEADS_ACTIVITIES_SUMMARY
WHERE GET(WRAPPED_ACTIVITIES,
          'custom.cf_LGyzSTMPy37y87rDOUmFXlZA42HPSIpbipeT2OsQNHW') IS NOT NULL
GROUP BY 1
ORDER BY activities DESC;


--checking count movement
USE ROLE ACCOUNTADMIN;
USE DATABASE SALES_ANALYTICS;
USE SCHEMA SILVER;
USE WAREHOUSE SALES_WH;

SELECT MIN(ACTIVITY_AT)::DATE AS earliest,
       MAX(ACTIVITY_AT)::DATE AS latest,
       COUNT(DISTINCT ACTIVITY_AT::DATE) AS distinct_days,
       COUNT(DISTINCT ACTIVITY_ID)       AS activities
FROM LEADS_ACTIVITIES_SUMMARY;

SELECT ACTIVITY_AT::DATE AS activity_date,
       COUNT(DISTINCT ACTIVITY_ID) AS strategy_calls
FROM LEADS_ACTIVITIES_SUMMARY
WHERE CUSTOM_ACTIVITY_ID = 'actitype_2VcSfZQX6FeIL8kkxy48C2'
GROUP BY 1
ORDER BY 1;


--checking SALES_DETAILS needing a PROGRAM column / ALL_STRATEGIES_DETAILS /OUTBOUND_PROSPECT_DIALS both need STATUS
USE ROLE ACCOUNTADMIN;
USE DATABASE SALES_ANALYTICS;
USE SCHEMA SILVER;
USE WAREHOUSE SALES_WH;

SELECT CUSTOM_ACTIVITY, CUSTOM_ACTIVITY_OUTCOME_NAME,
       COUNT(DISTINCT ACTIVITY_ID) AS activities
FROM LEADS_ACTIVITIES_SUMMARY
WHERE CUSTOM_ACTIVITY_ID IN ('actitype_3E85vFq3a06LlEzXT2N1kS',
                             'actitype_0FNk72Q8eSYX2MVd4A2UFx')
  AND CUSTOM_ACTIVITY_OUTCOME_NAME IS NOT NULL
GROUP BY 1, 2
ORDER BY 2;

SELECT CUSTOM_ACTIVITY_OUTCOME_NAME,
       COUNT(DISTINCT ACTIVITY_ID) AS activities
FROM LEADS_ACTIVITIES_SUMMARY
WHERE CUSTOM_ACTIVITY_ID IN ('actitype_2VcSfZQX6FeIL8kkxy48C2',
                             'actitype_6IrDujYE2WKg9QCFJdpXJk')
  AND CUSTOM_ACTIVITY_OUTCOME_NAME IS NOT NULL
GROUP BY 1
ORDER BY activities DESC;

SELECT GET(WRAPPED_ACTIVITIES,
           'custom.cf_v385AJ8HSgepKQ3rvqo4yOA3nn49eGqz39DOqojJG5M')::STRING AS setter_raw,
       GET(WRAPPED_ACTIVITIES,
           'custom.cf_Lv5lSqLOZwLrNhe5M7kWx2mF8Ge2Z23aw5NUNhbXvVS')::STRING AS closer_raw,
       COUNT(DISTINCT ACTIVITY_ID) AS activities
FROM LEADS_ACTIVITIES_SUMMARY
WHERE CUSTOM_ACTIVITY_ID IN ('actitype_2VcSfZQX6FeIL8kkxy48C2',
                             'actitype_3E85vFq3a06LlEzXT2N1kS')
GROUP BY 1, 2
ORDER BY activities DESC
LIMIT 15;



USE ROLE ACCOUNTADMIN;
USE DATABASE SALES_ANALYTICS;
USE SCHEMA SILVER;
USE WAREHOUSE SALES_WH;

SELECT CUSTOM_ACTIVITY_NAME, CUSTOM_ACTIVITY_OUTCOME_NAME, CUSTOM_ACTIVITY_OUTCOME_ID
FROM CUSTOM_ACTIVITIES
WHERE CUSTOM_ACTIVITY_ID IN (
  'actitype_38341SWOKRkRHHAqWEqSJu',
  'actitype_4tEv1xumZEk9vYYs7WxYy7',
  'actitype_2VcSfZQX6FeIL8kkxy48C2',
  'actitype_6IrDujYE2WKg9QCFJdpXJk',
  'actitype_3E85vFq3a06LlEzXT2N1kS',
  'actitype_0FNk72Q8eSYX2MVd4A2UFx'
)
ORDER BY 1, 2;

SELECT CUSTOM_ACTIVITY_OUTCOME_NAME,
       CUSTOM_ACTIVITY_OUTCOME,
       COUNT(DISTINCT ACTIVITY_ID) AS activities
FROM LEADS_ACTIVITIES_SUMMARY
WHERE CUSTOM_ACTIVITY_ID = 'actitype_3E85vFq3a06LlEzXT2N1kS'
  AND CUSTOM_ACTIVITY_OUTCOME_NAME IN ('Program', 'Sales Type', 'Payment Type', 'Contract Signed')
GROUP BY 1, 2
ORDER BY 1, activities DESC;


--
USE ROLE ACCOUNTADMIN;
USE DATABASE SALES_ANALYTICS;
USE WAREHOUSE SALES_WH;
CREATE SCHEMA IF NOT EXISTS GOLD;
USE SCHEMA GOLD;

CREATE OR REPLACE VIEW INBOUND_STRATEGIES_BOOKED AS
WITH base AS (
  SELECT s.LEAD_ID, s.ACTIVITY_ID, s.ACTIVITY_AT,
         s.DEA_INTERNAL_EMAIL, s.DEA_INTERNAL_NAME,
         GET(s.WRAPPED_ACTIVITIES,
             'custom.cf_h3tYb9J6yPK7J4PMExDGsEqPCf8kBGBrRNIur2Dm5aN')::STRING AS TRIAGE_OUTCOME,
         GET(s.WRAPPED_ACTIVITIES,
             'custom.cf_tHxOwx1Ysk0Xo6sRXhqIHToin8itnyaCHC1vkmHqugh')::STRING AS TRIAGE_DATE
  FROM SILVER.LEADS_ACTIVITIES_SUMMARY s
  WHERE s.CUSTOM_ACTIVITY_ID = 'actitype_38341SWOKRkRHHAqWEqSJu'
  QUALIFY ROW_NUMBER() OVER (PARTITION BY s.ACTIVITY_ID
                             ORDER BY s.CUSTOM_ACTIVITY_OUTCOME_NAME) = 1
)
SELECT LEAD_ID,
       ACTIVITY_AT::DATE                                   AS ACTIVITY_LOG_DATE,
       DEA_INTERNAL_EMAIL                                  AS SETTER_CLOSER_EMAIL,
       DEA_INTERNAL_NAME                                   AS SETTER_CLOSER_NAME,
       TRIAGE_OUTCOME                                      AS TRIAGE_CALL_OUTCOME,
       COALESCE(TRY_TO_DATE(TRIAGE_DATE), ACTIVITY_AT::DATE) AS TRIAGE_CALL_DATE,
       IFF(TRIAGE_OUTCOME = '1. Strategy Call Scheduled', 1, 0) AS STRATEGY_CALL_BOOKED,
       YEAR(ACTIVITY_AT) || '-W' || LPAD(WEEKOFYEAR(ACTIVITY_AT), 2, '0') AS SC_YEAR_WEEK
FROM base;

CREATE OR REPLACE VIEW OUTBOUND_STRATEGIES_BOOKED AS
WITH base AS (
  SELECT s.LEAD_ID, s.ACTIVITY_ID, s.ACTIVITY_AT,
         s.DEA_INTERNAL_EMAIL, s.DEA_INTERNAL_NAME,
         GET(s.WRAPPED_ACTIVITIES,
             'custom.cf_Q2fsrD8VpPaunZLtyiy7P3vG6qJTv0w1ESmlhdHU2ra')::STRING AS PROSPECT_OUTCOME,
         GET(s.WRAPPED_ACTIVITIES,
             'custom.cf_HYfcDO4JTrnLEw7zxYVEG6KfQKg9SVT0zGVJOD1F57X')::STRING AS CONTACT_DATE
  FROM SILVER.LEADS_ACTIVITIES_SUMMARY s
  WHERE s.CUSTOM_ACTIVITY_ID = 'actitype_4tEv1xumZEk9vYYs7WxYy7'
  QUALIFY ROW_NUMBER() OVER (PARTITION BY s.ACTIVITY_ID
                             ORDER BY s.CUSTOM_ACTIVITY_OUTCOME_NAME) = 1
)
SELECT LEAD_ID,
       ACTIVITY_AT::DATE                                    AS ACTIVITY_LOG_DATE,
       DEA_INTERNAL_EMAIL                                   AS SETTER_CLOSER_EMAIL,
       DEA_INTERNAL_NAME                                    AS SETTER_CLOSER_NAME,
       COALESCE(TRY_TO_DATE(CONTACT_DATE), ACTIVITY_AT::DATE) AS PROSPECT_CALL_DATE,
       IFF(PROSPECT_OUTCOME = '2. Strategy Call Scheduled', 1, 0) AS STRATEGY_CALL_BOOKED,
       YEAR(ACTIVITY_AT) || '-W' || LPAD(WEEKOFYEAR(ACTIVITY_AT), 2, '0') AS SC_YEAR_WEEK
FROM base;

CREATE OR REPLACE VIEW ALL_STRATEGIES_DETAILS AS
WITH base AS (
  SELECT s.LEAD_ID, s.ACTIVITY_ID, s.ACTIVITY_AT, s.CUSTOM_ACTIVITY,
         GET(s.WRAPPED_ACTIVITIES,
             'custom.cf_Lv5lSqLOZwLrNhe5M7kWx2mF8Ge2Z23aw5NUNhbXvVS')::STRING AS CLOSER_USER_ID,
         GET(s.WRAPPED_ACTIVITIES,
             'custom.cf_v385AJ8HSgepKQ3rvqo4yOA3nn49eGqz39DOqojJG5M')::STRING AS SETTER_USER_ID,
         COALESCE(
           GET(s.WRAPPED_ACTIVITIES,
               'custom.cf_dhJR4N7Rm6czuJthYGJP6KqUcuOzi7fqApGI7puWnMo')::STRING,
           GET(s.WRAPPED_ACTIVITIES,
               'custom.cf_Vg2LYILzny6yFvcSNpGUYXNVVbDGMu8pDEJsEx9xV13')::STRING
         ) AS SC_OUTCOME,
         COALESCE(
           GET(s.WRAPPED_ACTIVITIES,
               'custom.cf_XHq3brEgAdmZ8peVXr7pKJ0zSsLBZUhdZH1TKGI903g')::STRING,
           GET(s.WRAPPED_ACTIVITIES,
               'custom.cf_bxkCKis9eHZX3L10Ako1MU9l6VpaN4d38V5bJ6UuiIu')::STRING
         ) AS SC_DATE,
         GET(s.WRAPPED_ACTIVITIES,
             'custom.cf_LGyzSTMPy37y87rDOUmFXlZA42HPSIpbipeT2OsQNHW')::STRING AS OFFER
  FROM SILVER.LEADS_ACTIVITIES_SUMMARY s
  WHERE s.CUSTOM_ACTIVITY_ID IN ('actitype_2VcSfZQX6FeIL8kkxy48C2',
                                 'actitype_6IrDujYE2WKg9QCFJdpXJk')
  QUALIFY ROW_NUMBER() OVER (PARTITION BY s.ACTIVITY_ID
                             ORDER BY s.CUSTOM_ACTIVITY_OUTCOME_NAME) = 1
)
SELECT b.LEAD_ID,
       b.ACTIVITY_AT::DATE AS ACTIVITY_LOG_DATE,
       b.CUSTOM_ACTIVITY,
       CASE WHEN b.SC_OUTCOME IS NULL THEN NULL
            WHEN b.SC_OUTCOME IN ('1. Follow Up','5. Sale','6. Sale','6. Lost','7. Lost')
                 THEN 'Attended'
            ELSE 'Not Attended' END                          AS STATUS,
       cl.EMAIL                                              AS CLOSER_EMAIL,
       cl.DISPLAY_NAME                                       AS CLOSER_NAME,
       b.SC_OUTCOME                                          AS STRATEGY_CALL_OUTCOME,
       COALESCE(TRY_TO_DATE(b.SC_DATE), b.ACTIVITY_AT::DATE) AS DATE_OF_STRATEGY_CALL,
       b.OFFER                                               AS OFFER_PRESENTED,
       b.SETTER_USER_ID                                      AS SETTER,
       st.DISPLAY_NAME                                       AS SETTER_NAME
FROM base b
LEFT JOIN SILVER.CLOSE_CRM_USERS_PROCESSED cl ON cl.USER_ID = b.CLOSER_USER_ID
LEFT JOIN SILVER.CLOSE_CRM_USERS_PROCESSED st ON st.USER_ID = b.SETTER_USER_ID;

CREATE OR REPLACE VIEW SALES_DETAILS AS
WITH base AS (
  SELECT s.LEAD_ID, s.ACTIVITY_ID, s.ACTIVITY_AT,
         GET(s.WRAPPED_ACTIVITIES,
             'custom.cf_L8SxTxLGk516PU2p4sytYn0RStjaIx7mj4MhOXFhCKD')::STRING AS SALE_STATUS,
         GET(s.WRAPPED_ACTIVITIES,
             'custom.cf_v385AJ8HSgepKQ3rvqo4yOA3nn49eGqz39DOqojJG5M')::STRING AS SETTER_USER_ID,
         GET(s.WRAPPED_ACTIVITIES,
             'custom.cf_Lv5lSqLOZwLrNhe5M7kWx2mF8Ge2Z23aw5NUNhbXvVS')::STRING AS CLOSER_USER_ID,
         GET(s.WRAPPED_ACTIVITIES,
             'custom.cf_vIanPjPEit6ssajmWkcprF2V1nO1itfes8hOSnjmhfT')::STRING AS CONTRACT_VALUE_RAW,
         GET(s.WRAPPED_ACTIVITIES,
             'custom.cf_duzvav8KQ1PjbJLeAjqZna96ndGp3jO5U2JTfIuGFKi')::STRING AS DATE_OF_SALE_RAW,
         GET(s.WRAPPED_ACTIVITIES,
             'custom.cf_mXqKxcmjnlEW223wM4lgb04XyYwDm0GJ9v99xWHPWO2')::STRING AS PROGRAM,
         GET(s.WRAPPED_ACTIVITIES,
             'custom.cf_eyLbGJm9DYY7cuJk2otnCxhUEzK9ayEARiE81xPG5uY')::STRING AS CASH_COLLECTED_RAW
  FROM SILVER.LEADS_ACTIVITIES_SUMMARY s
  WHERE s.CUSTOM_ACTIVITY_ID IN ('actitype_3E85vFq3a06LlEzXT2N1kS',
                                 'actitype_0FNk72Q8eSYX2MVd4A2UFx')
  QUALIFY ROW_NUMBER() OVER (PARTITION BY s.ACTIVITY_ID
                             ORDER BY s.CUSTOM_ACTIVITY_OUTCOME_NAME) = 1
)
SELECT b.LEAD_ID,
       b.ACTIVITY_AT,
       b.SALE_STATUS,
       st.EMAIL                                                       AS SETTER_EMAIL,
       st.DISPLAY_NAME                                                AS SETTER_NAME,
       cl.EMAIL                                                       AS CLOSER_EMAIL,
       cl.DISPLAY_NAME                                                AS CLOSER_NAME,
       TRY_TO_DECIMAL(REGEXP_REPLACE(b.CONTRACT_VALUE_RAW, '[^0-9.]', ''), 18, 2)
                                                                      AS CONTRACTED_VALUE,
       COALESCE(TRY_TO_DATE(b.DATE_OF_SALE_RAW), b.ACTIVITY_AT::DATE) AS DATE_OF_SALE,
       b.PROGRAM,
       TRY_TO_DECIMAL(REGEXP_REPLACE(b.CASH_COLLECTED_RAW, '[^0-9.]', ''), 18, 2)
                                                                      AS CASH_COLLECTED
FROM base b
LEFT JOIN SILVER.CLOSE_CRM_USERS_PROCESSED cl ON cl.USER_ID = b.CLOSER_USER_ID
LEFT JOIN SILVER.CLOSE_CRM_USERS_PROCESSED st ON st.USER_ID = b.SETTER_USER_ID;

CREATE OR REPLACE VIEW OUTBOUND_PROSPECT_DIALS AS
SELECT s.LEAD_ID,
       s.ACTIVITY_AT::DATE AS ACTIVITY_LOG_DATE,
       YEAR(s.ACTIVITY_AT) || '-W' || LPAD(WEEKOFYEAR(s.ACTIVITY_AT), 2, '0') AS PROSPECT_YEAR_WEEK,
       s.CUSTOM_ACTIVITY,
       CASE WHEN GET(s.WRAPPED_ACTIVITIES,
                     'custom.cf_Q2fsrD8VpPaunZLtyiy7P3vG6qJTv0w1ESmlhdHU2ra')::STRING
                 = '2. Strategy Call Scheduled' THEN 'Set' ELSE 'Not Set' END AS STATUS,
       s.CUSTOM_ACTIVITY_OUTCOME_NAME,
       s.CUSTOM_ACTIVITY_OUTCOME,
       s.DEA_INTERNAL_EMAIL AS SETTER_CLOSER_EMAIL,
       s.DEA_INTERNAL_NAME  AS SETTER_CLOSER_NAME
FROM SILVER.LEADS_ACTIVITIES_SUMMARY s
WHERE s.CUSTOM_ACTIVITY_ID = 'actitype_4tEv1xumZEk9vYYs7WxYy7';

SELECT 'INBOUND_STRATEGIES_BOOKED'  AS view_name, COUNT(*) AS rows_,
       SUM(STRATEGY_CALL_BOOKED) AS booked FROM INBOUND_STRATEGIES_BOOKED
UNION ALL
SELECT 'OUTBOUND_STRATEGIES_BOOKED', COUNT(*), SUM(STRATEGY_CALL_BOOKED)
FROM OUTBOUND_STRATEGIES_BOOKED
UNION ALL
SELECT 'ALL_STRATEGIES_DETAILS', COUNT(*), SUM(IFF(STATUS='Attended',1,0))
FROM ALL_STRATEGIES_DETAILS
UNION ALL
SELECT 'SALES_DETAILS', COUNT(*), COUNT(CONTRACTED_VALUE) FROM SALES_DETAILS
UNION ALL
SELECT 'OUTBOUND_PROSPECT_DIALS', COUNT(*), COUNT(DISTINCT LEAD_ID)
FROM OUTBOUND_PROSPECT_DIALS;