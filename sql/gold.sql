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


--leads routed by which entry activity they carry
USE ROLE ACCOUNTADMIN;
USE DATABASE SALES_ANALYTICS;
USE SCHEMA GOLD;
USE WAREHOUSE SALES_WH;

CREATE OR REPLACE VIEW LEAD_ENTRY_ROUTE AS
SELECT LEAD_ID,
       MAX(IFF(CUSTOM_ACTIVITY_ID = 'actitype_38341SWOKRkRHHAqWEqSJu', 1, 0)) AS HAS_TRIAGE,
       MAX(IFF(CUSTOM_ACTIVITY_ID = 'actitype_4tEv1xumZEk9vYYs7WxYy7', 1, 0)) AS HAS_PROSPECT
FROM SILVER.LEADS_ACTIVITIES_SUMMARY
GROUP BY LEAD_ID;

CREATE OR REPLACE VIEW RPT_OUTBOUND_SETTER AS
WITH dial_agg AS (
  SELECT d.ACTIVITY_LOG_DATE          AS dial_date,
         d.SETTER_CLOSER_NAME         AS setter,
         COUNT(*)                     AS total_outbound_calls,
         COUNT(DISTINCT d.LEAD_ID)    AS total_leads_touched,
         SUM(d.STRATEGY_CALL_BOOKED)  AS outbound_set
  FROM OUTBOUND_STRATEGIES_BOOKED d
  GROUP BY 1, 2
),
sc_agg AS (
  SELECT s.ACTIVITY_LOG_DATE                      AS dt,
         s.SETTER_NAME                            AS setter,
         SUM(IFF(s.STATUS = 'Attended', 1, 0))    AS total_closer_show,
         SUM(IFF(s.OFFER_PRESENTED = 'Yes', 1, 0)) AS total_offer
  FROM ALL_STRATEGIES_DETAILS s
  JOIN LEAD_ENTRY_ROUTE r ON r.LEAD_ID = s.LEAD_ID
  WHERE r.HAS_PROSPECT = 1
  GROUP BY 1, 2
),
sale_agg AS (
  SELECT sd.DATE_OF_SALE           AS dt,
         sd.SETTER_NAME            AS setter,
         COUNT(*)                  AS total_sale,
         SUM(sd.CONTRACTED_VALUE)  AS total_revenue
  FROM SALES_DETAILS sd
  JOIN LEAD_ENTRY_ROUTE r ON r.LEAD_ID = sd.LEAD_ID
  WHERE r.HAS_PROSPECT = 1
  GROUP BY 1, 2
),
spine AS (
  SELECT dial_date AS dt, setter FROM dial_agg
  UNION
  SELECT dt, setter FROM sc_agg
  UNION
  SELECT dt, setter FROM sale_agg
)
SELECT sp.dt                                        AS dial_date,
       sp.setter,
       COALESCE(d.total_outbound_calls, 0)          AS total_outbound_calls,
       COALESCE(d.total_leads_touched, 0)           AS total_leads_touched,
       COALESCE(d.outbound_set, 0)                  AS outbound_set,
       COALESCE(c.total_closer_show, 0)             AS total_closer_show,
       COALESCE(c.total_offer, 0)                   AS total_offer,
       COALESCE(s.total_sale, 0)                    AS total_sale,
       ROUND(COALESCE(d.outbound_set,0)      / NULLIF(d.total_outbound_calls,0), 4) AS dial_to_set_rate,
       ROUND(COALESCE(c.total_closer_show,0) / NULLIF(d.outbound_set,0),         4) AS set_to_show_rate,
       ROUND(COALESCE(s.total_sale,0)        / NULLIF(c.total_closer_show,0),    4) AS show_to_sale_rate,
       COALESCE(s.total_revenue, 0)                 AS total_revenue,
       ROUND(s.total_revenue / NULLIF(s.total_sale, 0), 2) AS average_order_value
FROM spine sp
LEFT JOIN dial_agg d ON d.dial_date = sp.dt AND d.setter = sp.setter
LEFT JOIN sc_agg   c ON c.dt        = sp.dt AND c.setter = sp.setter
LEFT JOIN sale_agg s ON s.dt        = sp.dt AND s.setter = sp.setter;

CREATE OR REPLACE VIEW RPT_INBOUND_SETTER AS
WITH triage_agg AS (
  SELECT i.TRIAGE_CALL_DATE       AS triage_date,
         i.SETTER_CLOSER_NAME     AS setter,
         COUNT(*)                 AS inbound_booked,
         SUM(IFF(i.TRIAGE_CALL_OUTCOME IS NOT NULL
                 AND i.TRIAGE_CALL_OUTCOME <> '6. No Show', 1, 0)) AS inbound_taken,
         SUM(i.STRATEGY_CALL_BOOKED) AS triage_set
  FROM INBOUND_STRATEGIES_BOOKED i
  GROUP BY 1, 2
),
sc_agg AS (
  SELECT s.ACTIVITY_LOG_DATE                       AS dt,
         s.SETTER_NAME                             AS setter,
         COUNT(*)                                  AS strategy_call_booked,
         SUM(IFF(s.STATUS = 'Attended', 1, 0))     AS strategy_call_taken,
         SUM(IFF(s.OFFER_PRESENTED = 'Yes', 1, 0)) AS total_offer
  FROM ALL_STRATEGIES_DETAILS s
  JOIN LEAD_ENTRY_ROUTE r ON r.LEAD_ID = s.LEAD_ID
  WHERE r.HAS_TRIAGE = 1
  GROUP BY 1, 2
),
sale_agg AS (
  SELECT sd.DATE_OF_SALE          AS dt,
         sd.SETTER_NAME           AS setter,
         COUNT(*)                 AS total_sales,
         SUM(sd.CONTRACTED_VALUE) AS total_revenue
  FROM SALES_DETAILS sd
  JOIN LEAD_ENTRY_ROUTE r ON r.LEAD_ID = sd.LEAD_ID
  WHERE r.HAS_TRIAGE = 1
  GROUP BY 1, 2
),
spine AS (
  SELECT triage_date AS dt, setter FROM triage_agg
  UNION
  SELECT dt, setter FROM sc_agg
  UNION
  SELECT dt, setter FROM sale_agg
)
SELECT sp.dt                                   AS triage_date,
       sp.setter,
       COALESCE(t.inbound_booked, 0)           AS inbound_booked,
       COALESCE(t.inbound_taken, 0)            AS inbound_taken,
       ROUND(COALESCE(t.inbound_taken,0) / NULLIF(t.inbound_booked,0), 4) AS show_rate,
       ROUND(COALESCE(t.triage_set,0)    / NULLIF(t.inbound_taken,0),  4) AS triage_set_rate,
       COALESCE(c.strategy_call_booked, 0)     AS strategy_call_booked,
       COALESCE(c.strategy_call_taken, 0)      AS strategy_call_taken,
       ROUND(COALESCE(c.total_offer,0)   / NULLIF(c.strategy_call_taken,0), 4) AS offer_rate,
       COALESCE(s.total_sales, 0)              AS total_sales,
       ROUND(COALESCE(s.total_sales,0)   / NULLIF(t.inbound_taken,0), 4) AS sale_rate,
       ROUND(s.total_revenue / NULLIF(s.total_sales, 0), 2) AS average_order_value
FROM spine sp
LEFT JOIN triage_agg t ON t.triage_date = sp.dt AND t.setter = sp.setter
LEFT JOIN sc_agg     c ON c.dt          = sp.dt AND c.setter = sp.setter
LEFT JOIN sale_agg   s ON s.dt          = sp.dt AND s.setter = sp.setter;

SELECT 'outbound' AS report, COUNT(*) AS rows_,
       COUNT(DISTINCT setter) AS setters,
       SUM(total_outbound_calls) AS calls, SUM(outbound_set) AS sets,
       SUM(total_sale) AS sales, SUM(total_revenue) AS revenue
FROM RPT_OUTBOUND_SETTER
UNION ALL
SELECT 'inbound', COUNT(*), COUNT(DISTINCT setter),
       SUM(inbound_booked), SUM(strategy_call_booked),
       SUM(total_sales), NULL
FROM RPT_INBOUND_SETTER;

SELECT * FROM RPT_OUTBOUND_SETTER
ORDER BY total_outbound_calls DESC NULLS LAST
LIMIT 15;


--
USE ROLE ACCOUNTADMIN;
USE DATABASE SALES_ANALYTICS;
USE SCHEMA GOLD;
USE WAREHOUSE SALES_WH;

CREATE OR REPLACE VIEW OUTBOUND_SETTING_DIAL AS
SELECT LEAD_ID,
       ACTIVITY_LOG_DATE  AS DIAL_DATE,
       SETTER_CLOSER_NAME AS SETTER
FROM OUTBOUND_STRATEGIES_BOOKED
WHERE STRATEGY_CALL_BOOKED = 1
QUALIFY ROW_NUMBER() OVER (PARTITION BY LEAD_ID
                           ORDER BY ACTIVITY_LOG_DATE) = 1;

CREATE OR REPLACE VIEW INBOUND_SETTING_TRIAGE AS
SELECT LEAD_ID,
       TRIAGE_CALL_DATE   AS TRIAGE_DATE,
       SETTER_CLOSER_NAME AS SETTER
FROM INBOUND_STRATEGIES_BOOKED
WHERE STRATEGY_CALL_BOOKED = 1
QUALIFY ROW_NUMBER() OVER (PARTITION BY LEAD_ID
                           ORDER BY TRIAGE_CALL_DATE) = 1;

CREATE OR REPLACE VIEW RPT_OUTBOUND_SETTER AS
WITH dial_agg AS (
  SELECT ACTIVITY_LOG_DATE          AS dial_date,
         SETTER_CLOSER_NAME         AS setter,
         COUNT(*)                   AS total_outbound_calls,
         COUNT(DISTINCT LEAD_ID)    AS total_leads_touched,
         SUM(STRATEGY_CALL_BOOKED)  AS outbound_set
  FROM OUTBOUND_STRATEGIES_BOOKED
  GROUP BY 1, 2
),
sc_cohort AS (
  SELECT d.DIAL_DATE AS dt, d.SETTER AS setter,
         SUM(IFF(s.STATUS = 'Attended', 1, 0))     AS total_closer_show,
         SUM(IFF(s.OFFER_PRESENTED = 'Yes', 1, 0)) AS total_offer
  FROM OUTBOUND_SETTING_DIAL d
  JOIN ALL_STRATEGIES_DETAILS s ON s.LEAD_ID = d.LEAD_ID
  GROUP BY 1, 2
),
sale_cohort AS (
  SELECT d.DIAL_DATE AS dt, d.SETTER AS setter,
         COUNT(*)                 AS total_sale,
         SUM(sd.CONTRACTED_VALUE) AS total_revenue
  FROM OUTBOUND_SETTING_DIAL d
  JOIN SALES_DETAILS sd ON sd.LEAD_ID = d.LEAD_ID
  GROUP BY 1, 2
),
spine AS (
  SELECT dial_date AS dt, setter FROM dial_agg
  UNION
  SELECT dt, setter FROM sc_cohort
  UNION
  SELECT dt, setter FROM sale_cohort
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
LEFT JOIN dial_agg    d ON d.dial_date = sp.dt AND d.setter = sp.setter
LEFT JOIN sc_cohort   c ON c.dt        = sp.dt AND c.setter = sp.setter
LEFT JOIN sale_cohort s ON s.dt        = sp.dt AND s.setter = sp.setter;

CREATE OR REPLACE VIEW RPT_INBOUND_SETTER AS
WITH triage_agg AS (
  SELECT TRIAGE_CALL_DATE    AS triage_date,
         SETTER_CLOSER_NAME  AS setter,
         COUNT(*)            AS inbound_booked,
         SUM(IFF(TRIAGE_CALL_OUTCOME IS NOT NULL
                 AND TRIAGE_CALL_OUTCOME <> '6. No Show', 1, 0)) AS inbound_taken,
         SUM(STRATEGY_CALL_BOOKED) AS triage_set
  FROM INBOUND_STRATEGIES_BOOKED
  GROUP BY 1, 2
),
sc_cohort AS (
  SELECT t.TRIAGE_DATE AS dt, t.SETTER AS setter,
         COUNT(*)                                  AS strategy_call_booked,
         SUM(IFF(s.STATUS = 'Attended', 1, 0))     AS strategy_call_taken,
         SUM(IFF(s.OFFER_PRESENTED = 'Yes', 1, 0)) AS total_offer
  FROM INBOUND_SETTING_TRIAGE t
  JOIN ALL_STRATEGIES_DETAILS s ON s.LEAD_ID = t.LEAD_ID
  GROUP BY 1, 2
),
sale_cohort AS (
  SELECT t.TRIAGE_DATE AS dt, t.SETTER AS setter,
         COUNT(*)                 AS total_sales,
         SUM(sd.CONTRACTED_VALUE) AS total_revenue
  FROM INBOUND_SETTING_TRIAGE t
  JOIN SALES_DETAILS sd ON sd.LEAD_ID = t.LEAD_ID
  GROUP BY 1, 2
),
spine AS (
  SELECT triage_date AS dt, setter FROM triage_agg
  UNION
  SELECT dt, setter FROM sc_cohort
  UNION
  SELECT dt, setter FROM sale_cohort
)
SELECT sp.dt                             AS triage_date,
       sp.setter,
       COALESCE(t.inbound_booked, 0)     AS inbound_booked,
       COALESCE(t.inbound_taken, 0)      AS inbound_taken,
       ROUND(COALESCE(t.inbound_taken,0) / NULLIF(t.inbound_booked,0), 4) AS show_rate,
       ROUND(COALESCE(t.triage_set,0)    / NULLIF(t.inbound_taken,0),  4) AS triage_set_rate,
       COALESCE(c.strategy_call_booked, 0) AS strategy_call_booked,
       COALESCE(c.strategy_call_taken, 0)  AS strategy_call_taken,
       ROUND(COALESCE(c.total_offer,0)  / NULLIF(c.strategy_call_taken,0), 4) AS offer_rate,
       COALESCE(s.total_sales, 0)        AS total_sales,
       ROUND(COALESCE(s.total_sales,0)  / NULLIF(t.inbound_taken,0), 4) AS sale_rate,
       ROUND(s.total_revenue / NULLIF(s.total_sales, 0), 2) AS average_order_value
FROM spine sp
LEFT JOIN triage_agg  t ON t.triage_date = sp.dt AND t.setter = sp.setter
LEFT JOIN sc_cohort   c ON c.dt          = sp.dt AND c.setter = sp.setter
LEFT JOIN sale_cohort s ON s.dt          = sp.dt AND s.setter = sp.setter;

SELECT 'outbound' AS report, COUNT(*) AS rows_, COUNT(DISTINCT setter) AS setters,
       SUM(total_outbound_calls) AS calls, SUM(outbound_set) AS sets,
       SUM(total_closer_show) AS shows, SUM(total_sale) AS sales,
       SUM(total_revenue) AS revenue
FROM RPT_OUTBOUND_SETTER
UNION ALL
SELECT 'inbound', COUNT(*), COUNT(DISTINCT setter),
       SUM(inbound_booked), SUM(strategy_call_booked),
       SUM(strategy_call_taken), SUM(total_sales), NULL
FROM RPT_INBOUND_SETTER;

SELECT DATEDIFF('day', d.DIAL_DATE, s.ACTIVITY_LOG_DATE) AS lag_days,
       COUNT(*) AS strategy_calls
FROM OUTBOUND_SETTING_DIAL d
JOIN ALL_STRATEGIES_DETAILS s ON s.LEAD_ID = d.LEAD_ID
GROUP BY 1
ORDER BY 1;

SELECT COUNT(*) AS sales_total,
       COUNT(d.LEAD_ID) AS sales_from_outbound_dial,
       COUNT(t.LEAD_ID) AS sales_from_triage,
       COUNT(*) - COUNT(d.LEAD_ID) - COUNT(t.LEAD_ID) AS sales_unattributed
FROM SALES_DETAILS sd
LEFT JOIN OUTBOUND_SETTING_DIAL   d ON d.LEAD_ID = sd.LEAD_ID
LEFT JOIN INBOUND_SETTING_TRIAGE  t ON t.LEAD_ID = sd.LEAD_ID;

SELECT * FROM RPT_OUTBOUND_SETTER
ORDER BY outbound_set DESC NULLS LAST
LIMIT 15;



--fix negative lags
USE ROLE ACCOUNTADMIN;
USE DATABASE SALES_ANALYTICS;
USE SCHEMA GOLD;
USE WAREHOUSE SALES_WH;

DESCRIBE VIEW ALL_STRATEGIES_DETAILS;

DESCRIBE VIEW SALES_DETAILS;



USE ROLE ACCOUNTADMIN;
USE DATABASE SALES_ANALYTICS;
USE SCHEMA GOLD;
USE WAREHOUSE SALES_WH;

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
         SUM(IFF(OFFER_PRESENTED = 'Yes', 1, 0)) AS total_offer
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
LEFT JOIN dial_agg d ON d.dial_date = sp.dt AND d.setter = sp.setter
LEFT JOIN sc_agg   c ON c.dt        = sp.dt AND c.setter = sp.setter
LEFT JOIN sale_agg s ON s.dt        = sp.dt AND s.setter = sp.setter;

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
         SUM(IFF(OFFER_PRESENTED = 'Yes', 1, 0)) AS total_offer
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
LEFT JOIN triage_agg t ON t.triage_date = sp.dt AND t.setter = sp.setter
LEFT JOIN sc_agg     c ON c.dt          = sp.dt AND c.setter = sp.setter
LEFT JOIN sale_agg   s ON s.dt          = sp.dt AND s.setter = sp.setter;

SELECT MIN(DATEDIFF('day', DIAL_DATE, ACTIVITY_LOG_DATE)) AS min_lag,
       MAX(DATEDIFF('day', DIAL_DATE, ACTIVITY_LOG_DATE)) AS max_lag,
       COUNT(*)                        AS attributed_calls,
       COUNT(DISTINCT SC_ROW_KEY)      AS distinct_calls
FROM OUTBOUND_SC_ATTRIBUTED;

SELECT 'outbound' AS report, COUNT(*) AS rows_, COUNT(DISTINCT setter) AS setters,
       SUM(total_outbound_calls) AS calls, SUM(outbound_set) AS sets,
       SUM(total_closer_show) AS shows, SUM(total_sale) AS sales,
       SUM(total_revenue) AS revenue
FROM RPT_OUTBOUND_SETTER
UNION ALL
SELECT 'inbound', COUNT(*), COUNT(DISTINCT setter),
       SUM(inbound_booked), SUM(strategy_call_booked),
       SUM(strategy_call_taken), SUM(total_sales), NULL
FROM RPT_INBOUND_SETTER;

SELECT dial_date, setter, total_outbound_calls, outbound_set,
       total_closer_show, total_sale, total_revenue, average_order_value
FROM RPT_OUTBOUND_SETTER
WHERE total_sale > 0
ORDER BY total_revenue DESC
LIMIT 20;

SELECT COUNT(*) AS strategy_calls,
       COUNT(DATE_OF_STRATEGY_CALL) AS with_scheduled_date,
       SUM(IFF(DATE_OF_STRATEGY_CALL = ACTIVITY_LOG_DATE, 1, 0)) AS same_date,
       SUM(IFF(DATE_OF_STRATEGY_CALL > ACTIVITY_LOG_DATE, 1, 0)) AS scheduled_later,
       SUM(IFF(DATE_OF_STRATEGY_CALL < ACTIVITY_LOG_DATE, 1, 0)) AS scheduled_earlier,
       MIN(DATEDIFF('day', ACTIVITY_LOG_DATE, DATE_OF_STRATEGY_CALL)) AS min_offset,
       MAX(DATEDIFF('day', ACTIVITY_LOG_DATE, DATE_OF_STRATEGY_CALL)) AS max_offset
FROM ALL_STRATEGIES_DETAILS;

--
USE ROLE ACCOUNTADMIN;
USE DATABASE SALES_ANALYTICS;
USE SCHEMA GOLD;
USE WAREHOUSE SALES_WH;

SELECT CASE
         WHEN logged_after < 0   THEN 'a. logged BEFORE call date'
         WHEN logged_after = 0   THEN 'b. same day'
         WHEN logged_after <= 3  THEN 'c. 1-3 days after'
         WHEN logged_after <= 7  THEN 'd. 4-7 days after'
         WHEN logged_after <= 30 THEN 'e. 8-30 days after'
         WHEN logged_after <= 90 THEN 'f. 31-90 days after'
         ELSE                         'g. over 90 days after'
       END AS bucket,
       COUNT(*)          AS strategy_calls,
       MIN(logged_after) AS min_days,
       MAX(logged_after) AS max_days
FROM (
  SELECT DATEDIFF('day', DATE_OF_STRATEGY_CALL, ACTIVITY_LOG_DATE) AS logged_after
  FROM ALL_STRATEGIES_DETAILS
)
GROUP BY 1
ORDER BY 1;

SELECT LEAD_ID, ACTIVITY_LOG_DATE, DATE_OF_STRATEGY_CALL,
       DATEDIFF('day', DATE_OF_STRATEGY_CALL, ACTIVITY_LOG_DATE) AS logged_after,
       STATUS, STRATEGY_CALL_OUTCOME, SETTER_NAME
FROM ALL_STRATEGIES_DETAILS
WHERE DATEDIFF('day', DATE_OF_STRATEGY_CALL, ACTIVITY_LOG_DATE) > 90
ORDER BY logged_after DESC
LIMIT 20;

SELECT COUNT(*) AS cells_with_sets,
       SUM(IFF(set_to_show_rate > 1, 1, 0)) AS cells_over_one,
       MAX(set_to_show_rate)                AS max_set_to_show,
       SUM(outbound_set)                    AS total_sets,
       SUM(total_closer_show)               AS total_shows
FROM RPT_OUTBOUND_SETTER
WHERE outbound_set > 0;

SELECT COUNT(*)                      AS strategy_call_rows,
       COUNT(DISTINCT LEAD_ID)       AS distinct_leads,
       ROUND(COUNT(*) / NULLIF(COUNT(DISTINCT LEAD_ID), 0), 2) AS rows_per_lead
FROM ALL_STRATEGIES_DETAILS;

WITH keyed AS (
  SELECT ROW_NUMBER() OVER (ORDER BY LEAD_ID, ACTIVITY_LOG_DATE) AS SC_ROW_KEY, LEAD_ID
  FROM ALL_STRATEGIES_DETAILS
)
SELECT COUNT(*)              AS strategy_calls,
       COUNT(o.SC_ROW_KEY)   AS traced_to_outbound_dial,
       COUNT(i.SC_ROW_KEY)   AS traced_to_triage,
       SUM(IFF(o.SC_ROW_KEY IS NULL AND i.SC_ROW_KEY IS NULL, 1, 0)) AS untraced
FROM keyed k
LEFT JOIN OUTBOUND_SC_ATTRIBUTED o ON o.SC_ROW_KEY = k.SC_ROW_KEY
LEFT JOIN INBOUND_SC_ATTRIBUTED  i ON i.SC_ROW_KEY = k.SC_ROW_KEY;


--finding tracability gap
USE ROLE ACCOUNTADMIN;
USE DATABASE SALES_ANALYTICS;
USE SCHEMA GOLD;
USE WAREHOUSE SALES_WH;

SELECT CUSTOM_ACTIVITY,
       COUNT(*) AS calls,
       SUM(IFF(DATEDIFF('day', DATE_OF_STRATEGY_CALL, ACTIVITY_LOG_DATE) > 90, 1, 0)) AS over_90_days,
       MEDIAN(DATEDIFF('day', DATE_OF_STRATEGY_CALL, ACTIVITY_LOG_DATE)) AS median_lag,
       MAX(DATEDIFF('day', DATE_OF_STRATEGY_CALL, ACTIVITY_LOG_DATE)) AS max_lag
FROM ALL_STRATEGIES_DETAILS
GROUP BY 1
ORDER BY 2 DESC;

WITH keyed AS (
  SELECT ROW_NUMBER() OVER (ORDER BY LEAD_ID, ACTIVITY_LOG_DATE) AS SC_ROW_KEY, LEAD_ID
  FROM ALL_STRATEGIES_DETAILS
)
SELECT COUNT(*)                        AS untraced_calls,
       COUNT(DISTINCT k.LEAD_ID)       AS untraced_leads,
       SUM(IFF(r.HAS_PROSPECT = 1, 1, 0)) AS lead_had_prospecting,
       SUM(IFF(r.HAS_TRIAGE   = 1, 1, 0)) AS lead_had_triage,
       SUM(IFF(COALESCE(r.HAS_PROSPECT,0) = 0
           AND COALESCE(r.HAS_TRIAGE,0)   = 0, 1, 0)) AS lead_had_neither
FROM keyed k
LEFT JOIN OUTBOUND_SC_ATTRIBUTED o ON o.SC_ROW_KEY = k.SC_ROW_KEY
LEFT JOIN INBOUND_SC_ATTRIBUTED  i ON i.SC_ROW_KEY = k.SC_ROW_KEY
LEFT JOIN LEAD_ENTRY_ROUTE       r ON r.LEAD_ID    = k.LEAD_ID
WHERE o.SC_ROW_KEY IS NULL AND i.SC_ROW_KEY IS NULL;

CREATE OR REPLACE VIEW RPT_CLOSER AS
WITH call_agg AS (
  SELECT CLOSER_NAME,
         TO_CHAR(DATE_OF_STRATEGY_CALL, 'YYYY-MM') AS call_year_month,
         COUNT(*) AS CALL_BOOKED,
         SUM(IFF(STRATEGY_CALL_OUTCOME = '2. Admin Cancel',          1, 0)) AS ADMIN_CANCEL,
         SUM(IFF(STRATEGY_CALL_OUTCOME = '8. Cancel- Nurture',       1, 0)) AS CANCEL_NURTURE,
         SUM(IFF(STRATEGY_CALL_OUTCOME = '3. Cancel- Not Interested',1, 0)) AS CANCEL_NOT_INTEREST,
         SUM(IFF(STRATEGY_CALL_OUTCOME = '4. No Show',               1, 0)) AS NO_SHOW,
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
LEFT JOIN call_agg c ON c.CLOSER_NAME = sp.CLOSER_NAME AND c.call_year_month = sp.call_year_month
LEFT JOIN sale_agg s ON s.CLOSER_NAME = sp.CLOSER_NAME AND s.call_year_month = sp.call_year_month;

SELECT COUNT(*)                   AS rows_,
       COUNT(DISTINCT CLOSER_NAME) AS closers,
       COUNT(DISTINCT call_year_month) AS months,
       SUM(CALL_BOOKED)           AS calls_booked,
       SUM(STRTGY_CALL_SHW)       AS shows,
       SUM(TOTAL_CANCEL)          AS cancels,
       SUM(NO_SHOW)               AS no_shows,
       SUM(sale)                  AS sales,
       SUM(cash_collected)        AS cash
FROM RPT_CLOSER;

SELECT call_year_month,
       COUNT(*) AS closer_rows,
       SUM(CALL_BOOKED) AS calls_booked,
       SUM(sale) AS sales
FROM RPT_CLOSER
GROUP BY 1
ORDER BY 1;

--field inventory
USE ROLE ACCOUNTADMIN;
USE DATABASE SALES_ANALYTICS;
USE SCHEMA SILVER;
USE WAREHOUSE SALES_WH;

SELECT CUSTOM_ACTIVITY_ID, CUSTOM_ACTIVITY_NAME,
       CUSTOM_ACTIVITY_OUTCOME_ID, CUSTOM_ACTIVITY_OUTCOME_NAME
FROM CUSTOM_ACTIVITIES
WHERE CUSTOM_ACTIVITY_OUTCOME_NAME ILIKE '%objection%'
   OR CUSTOM_ACTIVITY_OUTCOME_NAME ILIKE '%looking%'
ORDER BY CUSTOM_ACTIVITY_NAME, CUSTOM_ACTIVITY_OUTCOME_NAME;

DESCRIBE TABLE CUSTOM_ACTIVITIES_ALL_LEADS_DETAILS;

SELECT kv.key AS field_key,
       COUNT(*) AS occurrences,
       COUNT(DISTINCT kv.value::STRING) AS distinct_values,
       MIN(kv.value::STRING) AS sample_low,
       MAX(kv.value::STRING) AS sample_high
FROM CUSTOM_ACTIVITIES_ALL_LEADS_DETAILS,
     LATERAL FLATTEN(input => WRAPPED_ACTIVITIES) kv
WHERE kv.key ILIKE '%cf_aIN5Gtqq33tUCCBxFTW63FY6d3mofnKIfFqfWPkvNla%'
GROUP BY 1;


--label strings for 12 CASE branches
USE ROLE ACCOUNTADMIN;
USE DATABASE SALES_ANALYTICS;
USE SCHEMA SILVER;
USE WAREHOUSE SALES_WH;

SELECT TYPEOF(kv.value) AS value_type,
       COUNT(*)         AS occurrences
FROM CUSTOM_ACTIVITIES_ALL_LEADS_DETAILS,
     LATERAL FLATTEN(input => WRAPPED_ACTIVITIES) kv
WHERE kv.key = 'custom.cf_aIN5Gtqq33tUCCBxFTW63FY6d3mofnKIfFqfWPkvNla'
GROUP BY 1;

SELECT obj.value::STRING AS objection,
       COUNT(*)          AS occurrences,
       COUNT(DISTINCT ACTIVITY_ID) AS activities
FROM CUSTOM_ACTIVITIES_ALL_LEADS_DETAILS,
     LATERAL FLATTEN(input => WRAPPED_ACTIVITIES) kv,
     LATERAL FLATTEN(input => TRY_PARSE_JSON(kv.value::STRING)) obj
WHERE kv.key = 'custom.cf_aIN5Gtqq33tUCCBxFTW63FY6d3mofnKIfFqfWPkvNla'
GROUP BY 1
ORDER BY 2 DESC;

SELECT COUNT(*) AS activities_with_objections,
       SUM(IFF(GET(WRAPPED_ACTIVITIES,
               'custom.cf_Lv5lSqLOZwLrNhe5M7kWx2mF8Ge2Z23aw5NUNhbXvVS') IS NOT NULL, 1, 0)) AS with_closer,
       MIN(ACTIVITY_AT) AS earliest,
       MAX(ACTIVITY_AT) AS latest
FROM CUSTOM_ACTIVITIES_ALL_LEADS_DETAILS
WHERE GET(WRAPPED_ACTIVITIES,
          'custom.cf_aIN5Gtqq33tUCCBxFTW63FY6d3mofnKIfFqfWPkvNla') IS NOT NULL;


--
USE ROLE ACCOUNTADMIN;
USE DATABASE SALES_ANALYTICS;
USE SCHEMA GOLD;
USE WAREHOUSE SALES_WH;

CREATE OR REPLACE VIEW RPT_OBJECTIONS_FACED AS
WITH evaluated_calls AS (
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

SELECT COUNT(*)                     AS rows_,
       COUNT(DISTINCT closer_name)  AS closers,
       COUNT(DISTINCT activity_date) AS days,
       SUM(total_calls)             AS total_calls,
       SUM(money_count)             AS money,
       SUM(fear_count)              AS fear,
       SUM(hung_up_count)           AS hung_up,
       SUM(logistical_count)        AS logistical,
       SUM(no_obj_count)            AS no_obj,
       SUM(other_coaches_count)     AS other_coaches,
       SUM(partner_count)           AS partner,
       SUM(think_abt_it_count)      AS think_abt_it,
       SUM(time_count)              AS time_,
       SUM(trust_count)             AS trust,
       SUM(value_count)             AS value_,
       SUM(not_looking_count)       AS not_looking
FROM RPT_OBJECTIONS_FACED;

SELECT * FROM RPT_OBJECTIONS_FACED
ORDER BY total_calls DESC, activity_date DESC
LIMIT 15;


--
USE ROLE ACCOUNTADMIN;
USE DATABASE SALES_ANALYTICS;
USE SCHEMA GOLD;
USE WAREHOUSE SALES_WH;

SHOW STAGES IN DATABASE SALES_ANALYTICS;

SELECT CASE
         WHEN ARRAY_SIZE(objections) = 1
          AND objections[0]::STRING = 'No Show'                    THEN 'a. No Show only'
         WHEN ARRAY_CONTAINS('No Show'::VARIANT, objections)       THEN 'b. No Show plus real objections'
         ELSE                                                           'c. real objections only'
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
ORDER BY 1;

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