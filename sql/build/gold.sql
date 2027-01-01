-- =====================================================================
-- GOLD BUILD
-- Views only, in dependency order. Gold is read once a day by the export
-- step and by nothing else, so views rather than tables: a materialised
-- table with one daily reader is a cache with a refresh problem attached.
--
-- Match on activity type id, never on name. "16) CSM Prospecting Activity"
-- and "17) CSM Strategy Call Activity" contain the words Prospecting and
-- Strategy Call; a substring match pulls customer-success work into the
-- sales funnel.
-- =====================================================================

USE ROLE ACCOUNTADMIN;
USE DATABASE SALES_ANALYTICS;
USE WAREHOUSE SALES_WH;
CREATE SCHEMA IF NOT EXISTS GOLD;
USE SCHEMA GOLD;


-- ---------------------------------------------------------------------
-- 1. FUNNEL STAGE VIEWS. One per stage, all reading the Silver summary.
-- ---------------------------------------------------------------------

CREATE OR REPLACE VIEW INBOUND_STRATEGIES_BOOKED AS
WITH base AS (
  SELECT s.LEAD_ID, s.ACTIVITY_ID, s.ACTIVITY_AT,
         s.DEA_INTERNAL_EMAIL, s.DEA_INTERNAL_NAME,
         GET(s.WRAPPED_ACTIVITIES,
             'custom.cf_h3tYb9J6yPK7J4PMExDGsEqPCf8kBGBrRNIur2Dm5aN')::STRING AS TRIAGE_OUTCOME,
         GET(s.WRAPPED_ACTIVITIES,
             'custom.cf_tHxOwx1Ysk0Xo6sRXhqIHToin8itnyaCHC1vkmHqugh')::STRING AS TRIAGE_DATE
  FROM SILVER.LEADS_ACTIVITIES_SUMMARY s
  WHERE s.CUSTOM_ACTIVITY_ID = 'actitype_38341SWOKRkRHHAqWEqSJu'   -- 3) Triage Call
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
  WHERE s.CUSTOM_ACTIVITY_ID = 'actitype_4tEv1xumZEk9vYYs7WxYy7'   -- 1) Prospecting Activity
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
  WHERE s.CUSTOM_ACTIVITY_ID IN ('actitype_2VcSfZQX6FeIL8kkxy48C2',   -- 5) Strategy Call
                                 'actitype_6IrDujYE2WKg9QCFJdpXJk')   -- 6) SC Follow Up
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
  WHERE s.CUSTOM_ACTIVITY_ID IN ('actitype_3E85vFq3a06LlEzXT2N1kS',   -- 7) New Sale
                                 'actitype_0FNk72Q8eSYX2MVd4A2UFx')   -- 8) New Sale CPP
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
LEFT JOIN SILVER.CLOSE_CRM_USERS_PROCESSED st ON st.USER_ID = b.SETTER_USER_ID
-- Brief: a sale is valid only when the lead attended a strategy call.
-- Checked per lead, not by date, because forms are often logged late.
-- Sales left out here stay in Silver.
WHERE b.LEAD_ID IN (SELECT LEAD_ID FROM ALL_STRATEGIES_DETAILS WHERE STATUS = 'Attended');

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

-- Which entry activity a lead carries. Used by the untraced-call
-- diagnostic in checks/gold.sql.
CREATE OR REPLACE VIEW LEAD_ENTRY_ROUTE AS
SELECT LEAD_ID,
       MAX(IFF(CUSTOM_ACTIVITY_ID = 'actitype_38341SWOKRkRHHAqWEqSJu', 1, 0)) AS HAS_TRIAGE,
       MAX(IFF(CUSTOM_ACTIVITY_ID = 'actitype_4tEv1xumZEk9vYYs7WxYy7', 1, 0)) AS HAS_PROSPECT
FROM SILVER.LEADS_ACTIVITIES_SUMMARY
GROUP BY LEAD_ID;


-- ---------------------------------------------------------------------
-- 2. ATTRIBUTION.
--    A setter is credited on the date they dialled, not the date the
--    strategy call happened. Measured lag between the two: mode +2 days,
--    only 7.5% same-day, tail to +78. Crediting on the activity date put
--    zero sales against every high-volume setter row.
--
--    Last touch, not first: the booking dial must precede the call
--    (DIAL_DATE <= ACTIVITY_LOG_DATE) and the latest qualifying dial wins.
--    An earliest-dial rule credited 47 calls to a dial that happened after
--    them, producing lags as negative as -39 days.
-- ---------------------------------------------------------------------

CREATE OR REPLACE VIEW OUTBOUND_BOOKING_DIAL AS
SELECT LEAD_ID,
       ACTIVITY_LOG_DATE  AS DIAL_DATE,
       SETTER_CLOSER_NAME AS SETTER
FROM OUTBOUND_STRATEGIES_BOOKED
WHERE STRATEGY_CALL_BOOKED = 1;

CREATE OR REPLACE VIEW INBOUND_BOOKING_TRIAGE AS
SELECT LEAD_ID,
       TRIAGE_CALL_DATE   AS TRIAGE_DATE,
       SETTER_CLOSER_NAME AS SETTER
FROM INBOUND_STRATEGIES_BOOKED
WHERE STRATEGY_CALL_BOOKED = 1;

-- SC_ROW_KEY is synthesized because ALL_STRATEGIES_DETAILS does not
-- project ACTIVITY_ID: its QUALIFY references a column the SELECT never
-- returns, which is legal and easy to misread.

CREATE OR REPLACE VIEW OUTBOUND_SC_ATTRIBUTED AS
WITH strategy_calls AS (
  SELECT ROW_NUMBER() OVER (ORDER BY LEAD_ID, ACTIVITY_LOG_DATE) AS SC_ROW_KEY,
         LEAD_ID, ACTIVITY_LOG_DATE, DATE_OF_STRATEGY_CALL, STATUS, OFFER_PRESENTED
  FROM ALL_STRATEGIES_DETAILS
)
SELECT sc.SC_ROW_KEY, sc.LEAD_ID, sc.ACTIVITY_LOG_DATE, sc.STATUS, sc.OFFER_PRESENTED,
       d.DIAL_DATE, d.SETTER
FROM strategy_calls sc
JOIN OUTBOUND_BOOKING_DIAL d
  ON d.LEAD_ID = sc.LEAD_ID
 AND d.DIAL_DATE <= sc.ACTIVITY_LOG_DATE
QUALIFY ROW_NUMBER() OVER (PARTITION BY sc.SC_ROW_KEY
                           ORDER BY d.DIAL_DATE DESC, d.SETTER) = 1;

CREATE OR REPLACE VIEW OUTBOUND_SALE_ATTRIBUTED AS
WITH sales AS (
  SELECT ROW_NUMBER() OVER (ORDER BY LEAD_ID, ACTIVITY_AT) AS SALE_ROW_KEY,
         LEAD_ID, DATE_OF_SALE, CONTRACTED_VALUE, CASH_COLLECTED
  FROM SALES_DETAILS
)
SELECT sl.SALE_ROW_KEY, sl.LEAD_ID, sl.DATE_OF_SALE, sl.CONTRACTED_VALUE, sl.CASH_COLLECTED,
       d.DIAL_DATE, d.SETTER
FROM sales sl
JOIN OUTBOUND_BOOKING_DIAL d
  ON d.LEAD_ID = sl.LEAD_ID
 AND d.DIAL_DATE <= sl.DATE_OF_SALE
QUALIFY ROW_NUMBER() OVER (PARTITION BY sl.SALE_ROW_KEY
                           ORDER BY d.DIAL_DATE DESC, d.SETTER) = 1;

CREATE OR REPLACE VIEW INBOUND_SC_ATTRIBUTED AS
WITH strategy_calls AS (
  SELECT ROW_NUMBER() OVER (ORDER BY LEAD_ID, ACTIVITY_LOG_DATE) AS SC_ROW_KEY,
         LEAD_ID, ACTIVITY_LOG_DATE, STATUS, OFFER_PRESENTED
  FROM ALL_STRATEGIES_DETAILS
)
SELECT sc.SC_ROW_KEY, sc.LEAD_ID, sc.ACTIVITY_LOG_DATE, sc.STATUS, sc.OFFER_PRESENTED,
       t.TRIAGE_DATE, t.SETTER
FROM strategy_calls sc
JOIN INBOUND_BOOKING_TRIAGE t
  ON t.LEAD_ID = sc.LEAD_ID
 AND t.TRIAGE_DATE <= sc.ACTIVITY_LOG_DATE
QUALIFY ROW_NUMBER() OVER (PARTITION BY sc.SC_ROW_KEY
                           ORDER BY t.TRIAGE_DATE DESC, t.SETTER) = 1;

CREATE OR REPLACE VIEW INBOUND_SALE_ATTRIBUTED AS
WITH sales AS (
  SELECT ROW_NUMBER() OVER (ORDER BY LEAD_ID, ACTIVITY_AT) AS SALE_ROW_KEY,
         LEAD_ID, DATE_OF_SALE, CONTRACTED_VALUE, CASH_COLLECTED
  FROM SALES_DETAILS
)
SELECT sl.SALE_ROW_KEY, sl.LEAD_ID, sl.DATE_OF_SALE, sl.CONTRACTED_VALUE, sl.CASH_COLLECTED,
       t.TRIAGE_DATE, t.SETTER
FROM sales sl
JOIN INBOUND_BOOKING_TRIAGE t
  ON t.LEAD_ID = sl.LEAD_ID
 AND t.TRIAGE_DATE <= sl.DATE_OF_SALE
QUALIFY ROW_NUMBER() OVER (PARTITION BY sl.SALE_ROW_KEY
                           ORDER BY t.TRIAGE_DATE DESC, t.SETTER) = 1;


-- ---------------------------------------------------------------------
-- 3. THE FOUR REPORTS.
--    Column names follow the prescribed data model exactly, typos
--    included: avg_vaue, "Wsn't Lkng Fr Wht We Offrd%".
--
--    All three spine joins use EQUAL_NULL on the name column, not =.
--    Each report builds a spine by unioning its aggregates, then joins
--    back to them. A group whose setter or closer name is null appears
--    in the spine, but NULL = NULL is unknown rather than true, so it
--    fails to rejoin its own aggregate and COALESCE returns zero. The
--    row survives; its counts silently vanish. Measured: 8 strategy
--    calls with no closer name were being dropped from RPT_CLOSER.
-- ---------------------------------------------------------------------

CREATE OR REPLACE VIEW RPT_OUTBOUND_SETTER AS
WITH dial_agg AS (
  SELECT ACTIVITY_LOG_DATE         AS dial_date,
         SETTER_CLOSER_NAME        AS setter,
         COUNT(*)                  AS total_outbound_calls,
         COUNT(DISTINCT LEAD_ID)   AS total_leads_touched,
         SUM(STRATEGY_CALL_BOOKED) AS outbound_set
  FROM OUTBOUND_STRATEGIES_BOOKED
  GROUP BY 1, 2
),
sc_agg AS (
  SELECT DIAL_DATE AS dt, SETTER AS setter,
         SUM(IFF(STATUS = 'Attended', 1, 0))     AS total_closer_show,
         SUM(IFF(OFFER_PRESENTED = 'Yes' AND STATUS = 'Attended', 1, 0)) AS total_offer
  FROM OUTBOUND_SC_ATTRIBUTED
  GROUP BY 1, 2
),
sale_agg AS (
  SELECT DIAL_DATE AS dt, SETTER AS setter,
         COUNT(*)              AS total_sale,
         SUM(CONTRACTED_VALUE) AS total_revenue
  FROM OUTBOUND_SALE_ATTRIBUTED
  GROUP BY 1, 2
),
spine AS (
  SELECT dial_date AS dt, setter FROM dial_agg
  UNION
  SELECT dt, setter FROM sc_agg
  UNION
  SELECT dt, setter FROM sale_agg
)
SELECT sp.dt                               AS dial_date,
       sp.setter,
       COALESCE(d.total_outbound_calls, 0) AS total_outbound_calls,
       COALESCE(d.total_leads_touched, 0)  AS total_leads_touched,
       COALESCE(d.outbound_set, 0)         AS outbound_set,
       COALESCE(c.total_closer_show, 0)    AS total_closer_show,
       COALESCE(c.total_offer, 0)          AS total_offer,
       COALESCE(s.total_sale, 0)           AS total_sale,
       ROUND(COALESCE(d.outbound_set,0)      / NULLIF(d.total_outbound_calls,0), 4) AS dial_to_set_rate,
       ROUND(COALESCE(c.total_closer_show,0) / NULLIF(d.outbound_set,0),         4) AS set_to_show_rate,
       ROUND(COALESCE(s.total_sale,0)        / NULLIF(c.total_closer_show,0),    4) AS show_to_sale_rate,
       COALESCE(s.total_revenue, 0)        AS total_revenue,
       ROUND(s.total_revenue / NULLIF(s.total_sale, 0), 2) AS average_order_value
FROM spine sp
LEFT JOIN dial_agg d ON d.dial_date = sp.dt AND EQUAL_NULL(d.setter, sp.setter)
LEFT JOIN sc_agg   c ON c.dt        = sp.dt AND EQUAL_NULL(c.setter, sp.setter)
LEFT JOIN sale_agg s ON s.dt        = sp.dt AND EQUAL_NULL(s.setter, sp.setter);

CREATE OR REPLACE VIEW RPT_INBOUND_SETTER AS
WITH triage_agg AS (
  SELECT TRIAGE_CALL_DATE   AS triage_date,
         SETTER_CLOSER_NAME AS setter,
         COUNT(*)           AS inbound_booked,
         SUM(IFF(TRIAGE_CALL_OUTCOME IS NOT NULL
                 AND TRIAGE_CALL_OUTCOME <> '6. No Show', 1, 0)) AS inbound_taken,
         SUM(STRATEGY_CALL_BOOKED) AS triage_set
  FROM INBOUND_STRATEGIES_BOOKED
  GROUP BY 1, 2
),
sc_agg AS (
  SELECT TRIAGE_DATE AS dt, SETTER AS setter,
         COUNT(*)                                AS strategy_call_booked,
         SUM(IFF(STATUS = 'Attended', 1, 0))     AS strategy_call_taken,
         SUM(IFF(OFFER_PRESENTED = 'Yes' AND STATUS = 'Attended', 1, 0)) AS total_offer
  FROM INBOUND_SC_ATTRIBUTED
  GROUP BY 1, 2
),
sale_agg AS (
  SELECT TRIAGE_DATE AS dt, SETTER AS setter,
         COUNT(*)              AS total_sales,
         SUM(CONTRACTED_VALUE) AS total_revenue
  FROM INBOUND_SALE_ATTRIBUTED
  GROUP BY 1, 2
),
spine AS (
  SELECT triage_date AS dt, setter FROM triage_agg
  UNION
  SELECT dt, setter FROM sc_agg
  UNION
  SELECT dt, setter FROM sale_agg
)
SELECT sp.dt                               AS triage_date,
       sp.setter,
       COALESCE(t.inbound_booked, 0)       AS inbound_booked,
       COALESCE(t.inbound_taken, 0)        AS inbound_taken,
       ROUND(COALESCE(t.inbound_taken,0) / NULLIF(t.inbound_booked,0), 4) AS show_rate,
       ROUND(COALESCE(t.triage_set,0)    / NULLIF(t.inbound_taken,0),  4) AS triage_set_rate,
       COALESCE(c.strategy_call_booked, 0) AS strategy_call_booked,
       COALESCE(c.strategy_call_taken, 0)  AS strategy_call_taken,
       ROUND(COALESCE(c.total_offer,0) / NULLIF(c.strategy_call_taken,0), 4) AS offer_rate,
       COALESCE(s.total_sales, 0)          AS total_sales,
       ROUND(COALESCE(s.total_sales,0) / NULLIF(t.inbound_taken,0), 4) AS sale_rate,
       ROUND(s.total_revenue / NULLIF(s.total_sales, 0), 2) AS average_order_value
FROM spine sp
LEFT JOIN triage_agg t ON t.triage_date = sp.dt AND EQUAL_NULL(t.setter, sp.setter)
LEFT JOIN sc_agg     c ON c.dt          = sp.dt AND EQUAL_NULL(c.setter, sp.setter)
LEFT JOIN sale_agg   s ON s.dt          = sp.dt AND EQUAL_NULL(s.setter, sp.setter);

-- The brief lists both numberings of No Show (3, 4) and Cancel- Nurture (7, 8).
-- Strategy calls and follow-ups number the same outcome differently.
CREATE OR REPLACE VIEW RPT_CLOSER AS
WITH call_agg AS (
  SELECT CLOSER_NAME,
         TO_CHAR(DATE_OF_STRATEGY_CALL, 'YYYY-MM') AS call_year_month,
         COUNT(*) AS CALL_BOOKED,
         SUM(IFF(STRATEGY_CALL_OUTCOME = '2. Admin Cancel',          1, 0)) AS ADMIN_CANCEL,
         SUM(IFF(STRATEGY_CALL_OUTCOME IN ('7. Cancel- Nurture','8. Cancel- Nurture'), 1, 0)) AS CANCEL_NURTURE,
         SUM(IFF(STRATEGY_CALL_OUTCOME = '3. Cancel- Not Interested',1, 0)) AS CANCEL_NOT_INTEREST,
         SUM(IFF(STRATEGY_CALL_OUTCOME IN ('3. No Show','4. No Show'), 1, 0)) AS NO_SHOW,
         SUM(IFF(STATUS = 'Attended',                                1, 0)) AS STRTGY_CALL_SHW,
         SUM(IFF(STRATEGY_CALL_OUTCOME = '7. Lost',                  1, 0)) AS LOST
  FROM ALL_STRATEGIES_DETAILS
  WHERE DATE_OF_STRATEGY_CALL IS NOT NULL
  GROUP BY 1, 2
),
sale_agg AS (
  SELECT CLOSER_NAME,
         TO_CHAR(DATE_OF_SALE, 'YYYY-MM') AS call_year_month,
         COUNT(*)              AS sale,
         AVG(CONTRACTED_VALUE) AS avg_vaue,
         SUM(CASH_COLLECTED)   AS cash_collected
  FROM SALES_DETAILS
  WHERE DATE_OF_SALE IS NOT NULL
  GROUP BY 1, 2
),
spine AS (
  SELECT CLOSER_NAME, call_year_month FROM call_agg
  UNION
  SELECT CLOSER_NAME, call_year_month FROM sale_agg
)
SELECT sp.CLOSER_NAME,
       sp.call_year_month,
       COALESCE(c.CALL_BOOKED, 0)          AS CALL_BOOKED,
       COALESCE(c.ADMIN_CANCEL, 0)         AS ADMIN_CANCEL,
       COALESCE(c.CANCEL_NURTURE, 0)       AS CANCEL_NURTURE,
       COALESCE(c.CANCEL_NOT_INTEREST, 0)  AS CANCEL_NOT_INTEREST,
       COALESCE(c.ADMIN_CANCEL, 0)
         + COALESCE(c.CANCEL_NURTURE, 0)
         + COALESCE(c.CANCEL_NOT_INTEREST, 0) AS TOTAL_CANCEL,
       COALESCE(c.NO_SHOW, 0)              AS NO_SHOW,
       COALESCE(c.STRTGY_CALL_SHW, 0)      AS STRTGY_CALL_SHW,
       COALESCE(c.LOST, 0)                 AS LOST,
       COALESCE(s.sale, 0)                 AS sale,
       ROUND(s.avg_vaue, 2)                AS avg_vaue,
       COALESCE(s.cash_collected, 0)       AS cash_collected
FROM spine sp
LEFT JOIN call_agg c ON EQUAL_NULL(c.CLOSER_NAME, sp.CLOSER_NAME)
                    AND c.call_year_month = sp.call_year_month
LEFT JOIN sale_agg s ON EQUAL_NULL(s.CLOSER_NAME, sp.CLOSER_NAME)
                    AND s.call_year_month = sp.call_year_month;

-- A no-show is not an evaluated call, so it is excluded from the
-- denominator. Calls carrying No Show alongside a real objection stay in;
-- only no-show-only calls drop. The field holds 13 labels but the model
-- prescribes 12 columns, so a no-show-only call would otherwise add 1 to
-- total_calls and 0 to every count, understating every percentage.
-- Measured: 3,247 no-show-only, 13 mixed, 1,581 real-objection-only.
CREATE OR REPLACE VIEW RPT_OBJECTIONS_FACED AS
WITH all_calls AS (
  SELECT d.ACTIVITY_ID,
         DATE(d.ACTIVITY_AT) AS activity_date,
         GET(d.WRAPPED_ACTIVITIES,
             'custom.cf_Lv5lSqLOZwLrNhe5M7kWx2mF8Ge2Z23aw5NUNhbXvVS')::STRING AS closer_user_id,
         GET(d.WRAPPED_ACTIVITIES,
             'custom.cf_aIN5Gtqq33tUCCBxFTW63FY6d3mofnKIfFqfWPkvNla')      AS objections
  FROM SILVER.CUSTOM_ACTIVITIES_ALL_LEADS_DETAILS d
  WHERE GET(d.WRAPPED_ACTIVITIES,
            'custom.cf_aIN5Gtqq33tUCCBxFTW63FY6d3mofnKIfFqfWPkvNla') IS NOT NULL
),
evaluated_calls AS (
  SELECT ACTIVITY_ID, activity_date, closer_user_id, objections
  FROM all_calls
  WHERE NOT (ARRAY_SIZE(objections) = 1 AND objections[0]::STRING = 'No Show')
),
named_calls AS (
  SELECT e.ACTIVITY_ID,
         e.activity_date,
         COALESCE(
           NULLIF(TRIM(COALESCE(u.FIRST_NAME,'') || ' ' || COALESCE(u.LAST_NAME,'')), ''),
           u.EMAIL,
           e.closer_user_id
         ) AS closer_name,
         e.objections
  FROM evaluated_calls e
  LEFT JOIN SILVER.CLOSE_CRM_USERS_PROCESSED u ON u.USER_ID = e.closer_user_id
),
flagged AS (
  SELECT n.ACTIVITY_ID,
         n.activity_date,
         n.closer_name,
         MAX(IFF(obj.value::STRING = 'Money',                              1, 0)) AS is_money,
         MAX(IFF(obj.value::STRING = 'Fear',                               1, 0)) AS is_fear,
         MAX(IFF(obj.value::STRING = 'Hung Up',                            1, 0)) AS is_hung_up,
         MAX(IFF(obj.value::STRING = 'Logistical',                         1, 0)) AS is_logistical,
         MAX(IFF(obj.value::STRING = 'No Objections',                      1, 0)) AS is_no_obj,
         MAX(IFF(obj.value::STRING = 'Talking to Other Coaches',           1, 0)) AS is_other_coaches,
         MAX(IFF(obj.value::STRING = 'Partner',                            1, 0)) AS is_partner,
         MAX(IFF(obj.value::STRING = 'Think About It',                     1, 0)) AS is_think_abt_it,
         MAX(IFF(obj.value::STRING = 'Time',                               1, 0)) AS is_time,
         MAX(IFF(obj.value::STRING = 'Trust',                              1, 0)) AS is_trust,
         MAX(IFF(obj.value::STRING = 'Value',                              1, 0)) AS is_value,
         MAX(IFF(obj.value::STRING = 'Wasn''t Looking For What We Offered', 1, 0)) AS is_not_looking
  FROM named_calls n,
       LATERAL FLATTEN(input => n.objections) obj
  GROUP BY 1, 2, 3
)
SELECT closer_name,
       activity_date,
       COUNT(*)              AS total_calls,
       SUM(is_money)         AS money_count,
       SUM(is_fear)          AS fear_count,
       SUM(is_hung_up)       AS hung_up_count,
       SUM(is_logistical)    AS logistical_count,
       SUM(is_no_obj)        AS no_obj_count,
       SUM(is_other_coaches) AS other_coaches_count,
       SUM(is_partner)       AS partner_count,
       SUM(is_think_abt_it)  AS think_abt_it_count,
       SUM(is_time)          AS time_count,
       SUM(is_trust)         AS trust_count,
       SUM(is_value)         AS value_count,
       SUM(is_not_looking)   AS not_looking_count,
       ROUND(100.0 * SUM(is_money)         / NULLIF(COUNT(*), 0), 2) AS "Money%",
       ROUND(100.0 * SUM(is_fear)          / NULLIF(COUNT(*), 0), 2) AS "Fear%",
       ROUND(100.0 * SUM(is_hung_up)       / NULLIF(COUNT(*), 0), 2) AS "Hung Up%",
       ROUND(100.0 * SUM(is_logistical)    / NULLIF(COUNT(*), 0), 2) AS "Logistical%",
       ROUND(100.0 * SUM(is_no_obj)        / NULLIF(COUNT(*), 0), 2) AS "No Obj%",
       ROUND(100.0 * SUM(is_other_coaches) / NULLIF(COUNT(*), 0), 2) AS "Other Coaches%",
       ROUND(100.0 * SUM(is_partner)       / NULLIF(COUNT(*), 0), 2) AS "Partner%",
       ROUND(100.0 * SUM(is_think_abt_it)  / NULLIF(COUNT(*), 0), 2) AS "Think Abt It%",
       ROUND(100.0 * SUM(is_time)          / NULLIF(COUNT(*), 0), 2) AS "Time%",
       ROUND(100.0 * SUM(is_trust)         / NULLIF(COUNT(*), 0), 2) AS "Trust%",
       ROUND(100.0 * SUM(is_value)         / NULLIF(COUNT(*), 0), 2) AS "Value%",
       ROUND(100.0 * SUM(is_not_looking)   / NULLIF(COUNT(*), 0), 2) AS "Wsn't Lkng Fr Wht We Offrd%"
FROM flagged
GROUP BY 1, 2;
