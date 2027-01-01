-- =====================================================================
-- EXPORT
-- The file format for the four prescribed reports, and a listing of what
-- has been written. TASK_EXPORT does the writing each day.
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

-- The unloads live in SP_EXPORT_REPORTS (tasks.sql), which writes one
-- dated file per report per day. To export by hand:
--   CALL SALES_ANALYTICS.GOLD.SP_EXPORT_REPORTS();

LIST @SALES_ANALYTICS.BRONZE.SALES_STAGE/dea_setter_report/;
LIST @SALES_ANALYTICS.BRONZE.SALES_STAGE/dea_closer_report/;
