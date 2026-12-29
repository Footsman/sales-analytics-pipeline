-- =====================================================================
-- BRONZE BUILD
-- Lands raw JSON from S3. Drops nothing, transforms nothing.
-- Re-runnable: tables are created only if absent, and Snowflake's load
-- metadata skips files already loaded (remembered for 64 days).
-- =====================================================================

USE ROLE ACCOUNTADMIN;
USE DATABASE SALES_ANALYTICS;
USE SCHEMA BRONZE;
USE WAREHOUSE SALES_WH;

-- IF NOT EXISTS, never CREATE OR REPLACE. Bronze is the only durable
-- record of the source's rolling 60-day window; replacing these tables
-- destroys history that cannot be re-exported.

CREATE TABLE IF NOT EXISTS LEAD_ACTIVITIES_RAW (
  JSON_OBJECT VARIANT,
  INSERT_DATE TIMESTAMP_NTZ
);

CREATE TABLE IF NOT EXISTS CUSTOM_ACTIVITIES_RAW (
  JSON_OBJECT VARIANT,
  INSERT_DATE TIMESTAMP_NTZ
);

CREATE TABLE IF NOT EXISTS CLOSE_CRM_USERS_RAW (
  JSON_OBJECT VARIANT,
  INSERT_DATE TIMESTAMP_NTZ
);

CREATE TABLE IF NOT EXISTS LEADS_RAW (
  JSON_OBJECT VARIANT,
  INSERT_DATE TIMESTAMP_NTZ
);

-- Two envelope shapes in the source. lead_activites_raw and leads_raw
-- hold the payload directly. custom_activites_raw and close_crm_users_raw
-- have been through an export cycle already and carry an inner wrapper.
--
-- INSERT_DATE always comes from the Postgres column, never from the inner
-- envelope, so that all four tables mean the same thing by it. The inner
-- value is capture time; the column is load time.

COPY INTO LEAD_ACTIVITIES_RAW (JSON_OBJECT, INSERT_DATE)
FROM (SELECT $1:raw_data,
             $1:insert_date::TIMESTAMP_NTZ
      FROM @SALES_STAGE/sales_analytics/lead_activites_raw/)
FILE_FORMAT = (FORMAT_NAME = JSON_NDJSON)
ON_ERROR = 'CONTINUE';

COPY INTO CUSTOM_ACTIVITIES_RAW (JSON_OBJECT, INSERT_DATE)
FROM (SELECT $1:raw_data:JSON_OBJECT,
             $1:insert_date::TIMESTAMP_NTZ
      FROM @SALES_STAGE/sales_analytics/custom_activites_raw/)
FILE_FORMAT = (FORMAT_NAME = JSON_NDJSON)
ON_ERROR = 'CONTINUE';

COPY INTO CLOSE_CRM_USERS_RAW (JSON_OBJECT, INSERT_DATE)
FROM (SELECT $1:raw_data:JSON_OBJECT,
             $1:insert_date::TIMESTAMP_NTZ
      FROM @SALES_STAGE/sales_analytics/close_crm_users_raw/)
FILE_FORMAT = (FORMAT_NAME = JSON_NDJSON)
ON_ERROR = 'CONTINUE';

COPY INTO LEADS_RAW (JSON_OBJECT, INSERT_DATE)
FROM (SELECT $1:raw_data,
             $1:insert_date::TIMESTAMP_NTZ
      FROM @SALES_STAGE/sales_analytics/leads_raw/)
FILE_FORMAT = (FORMAT_NAME = JSON_NDJSON)
ON_ERROR = 'CONTINUE';
