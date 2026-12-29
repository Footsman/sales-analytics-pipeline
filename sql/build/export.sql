-- =====================================================================
-- EXPORT
-- Unloads the four prescribed reports to the stage. Runs only after the
-- Silver and Gold checks pass; a bad run must not reach this file.
--
-- Column names, including the data model's typos (avg_vaue,
-- Wsn't Lkng Fr Wht We Offrd%), are reproduced exactly so a reviewer
-- diffing against the reference sees no differences.
-- =====================================================================

USE ROLE ACCOUNTADMIN;
USE DATABASE SALES_ANALYTICS;
USE SCHEMA GOLD;
USE WAREHOUSE SALES_WH;

CREATE OR REPLACE FILE FORMAT SALES_ANALYTICS.GOLD.REPORT_CSV
  TYPE = CSV
  FIELD_DELIMITER = ','
  FIELD_OPTIONALLY_ENCLOSED_BY = '"'
  EMPTY_FIELD_AS_NULL = FALSE
  COMPRESSION = NONE;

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

LIST @SALES_ANALYTICS.BRONZE.SALES_STAGE/dea_setter_report/;
LIST @SALES_ANALYTICS.BRONZE.SALES_STAGE/dea_closer_report/;
