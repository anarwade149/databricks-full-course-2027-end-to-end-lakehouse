-- Databricks notebook source
-- 05 · Gold and analytics: build the star schema and find where MegaMart's money is leaking
-- Covers dimensional modelling, surrogate keys, point-in-time joins to an SCD2 dimension,
-- window functions, QUALIFY, ROLLUP, PIVOT, RFM and cohort analysis.

-- COMMAND ----------

USE CATALOG workspace;   -- change if your catalog differs (see _config)
USE SCHEMA retail_gold;

-- COMMAND ----------

-- Part A · Dimensional Modelling and Star Schema
-- 1 · Dimensions — Build date, store and product dimensions
CREATE OR REPLACE TABLE dim_date COMMENT 'Calendar dimension 2025–2026' AS
SELECT d                               AS date,
       year(d)                         AS year,
       quarter(d)                      AS quarter,
       month(d)                        AS month,
       date_format(d, 'MMM')           AS month_name,
       CAST(date_trunc('MONTH', d) AS DATE) AS month_start,
       weekofyear(d)                   AS week_of_year,
       date_format(d, 'EEEE')          AS day_name,
       dayofweek(d) IN (1, 7)          AS is_weekend
FROM (SELECT explode(sequence(DATE'2025-01-01', DATE'2026-12-31', INTERVAL 1 DAY)) AS d);

CREATE OR REPLACE TABLE dim_store COMMENT 'Stores incl. the online shop (S020)' AS
SELECT * EXCEPT (_hash) FROM retail_silver.stores;

CREATE OR REPLACE TABLE dim_product COMMENT 'Product catalogue (current prices)' AS
SELECT * EXCEPT (_hash), round(1 - unit_cost / list_price, 3) AS margin_pct FROM retail_silver.products;

-- COMMAND ----------

-- 2 · Customer dimension — Assign a key per version and use -1 for guest or unmatched sales
	
CREATE OR REPLACE TABLE dim_customer COMMENT 'Customer dimension, SCD Type 2, with unknown member -1' AS
SELECT xxhash64(customer_id, valid_from) AS customer_sk,
       customer_id, first_name, last_name, email, city, country, signup_date, loyalty_tier,
       CASE WHEN row_number() OVER (PARTITION BY customer_id ORDER BY valid_from) = 1
            THEN TIMESTAMP'1900-01-01' ELSE valid_from END AS valid_from,
       valid_to, is_current
FROM retail_silver.customers_scd2
UNION ALL
SELECT -1, NULL, 'Guest', 'Checkout', NULL, NULL, NULL, NULL, NULL, TIMESTAMP'1900-01-01', NULL, true;

-- COMMAND ----------
-- 3 · Sales Fact — Build the fact table for completed sales
CREATE OR REPLACE TABLE fact_sales
CLUSTER BY (order_date, store_id)
COMMENT 'Grain: one row per order line, completed orders only'
AS
SELECT i.order_id, i.line_no, o.order_date, o.order_ts, o.store_id, o.channel, o.payment_method, o.promo_code,
       i.product_id,
       COALESCE(c.customer_sk, -1)                  AS customer_sk,     -- Match the customer version valid at the time of sale
       o.customer_id,
       i.quantity, i.unit_price, i.discount_pct, i.net_amount,
       round(i.quantity * p.unit_cost, 2)           AS cost_amount,
       round(i.net_amount - i.quantity * p.unit_cost, 2) AS gross_margin,
       i.price_corrected
FROM retail_silver.order_items i
JOIN retail_silver.orders   o USING (order_id)
JOIN retail_silver.products p USING (product_id)
LEFT JOIN dim_customer c
  ON  o.customer_id = c.customer_id
  AND o.order_ts >= c.valid_from
  AND (o.order_ts < c.valid_to OR c.valid_to IS NULL)
WHERE o.status = 'completed';

-- COMMAND ----------
-- 4 · Returns Fact — Link refunds to original sales

CREATE OR REPLACE TABLE fact_returns
CLUSTER BY (return_date, return_store_id)
COMMENT 'Grain: one row per return. Enriched with what was actually paid for the item.'
AS
WITH sold AS (
  SELECT order_id, product_id, any_value(store_id) AS sold_store_id,
         sum(quantity) AS qty_sold, sum(net_amount) AS paid_amount
  FROM fact_sales GROUP BY ALL
)
SELECT r.return_id, r.order_id, r.product_id, r.return_date, r.return_ts,
       hour(r.return_ts)                                    AS return_hour,
       r.return_store_id, s.sold_store_id,
       r.quantity, r.refund_amount, r.reason, r.condition, r.processed_by, r.is_orphan,
       round(s.paid_amount / s.qty_sold * r.quantity, 2)    AS paid_for_returned_qty,
       round(try_divide(r.refund_amount, s.paid_amount / s.qty_sold * r.quantity), 2) AS refund_to_paid_ratio,
       coalesce(s.sold_store_id <> r.return_store_id, false) AS is_cross_store
FROM retail_silver.returns r
LEFT JOIN sold s USING (order_id, product_id);

-- COMMAND ----------

-- 5 · Data Validation — Check row counts and dimension relationships

SELECT 'sales lines'                       AS check, count(*) AS n FROM fact_sales UNION ALL
SELECT 'sales without customer version',   count(*) FROM fact_sales f LEFT ANTI JOIN dim_customer c USING (customer_sk) UNION ALL
SELECT 'sales without product',            count(*) FROM fact_sales f LEFT ANTI JOIN dim_product  p USING (product_id) UNION ALL
SELECT 'returns',                          count(*) FROM fact_returns;

-- COMMAND ----------

-- 6 · Monthly KPIs — Group sales by order date and refunds by return date
CREATE OR REPLACE TABLE monthly_kpis COMMENT 'Monthly revenue, margin and refunds — feeds the dashboard' AS
WITH s AS (SELECT CAST(date_trunc('MONTH', order_date) AS DATE) AS month, count(DISTINCT order_id) AS orders,
                  sum(net_amount) AS revenue, sum(gross_margin) AS gross_margin
           FROM fact_sales GROUP BY 1),
     r AS (SELECT CAST(date_trunc('MONTH', return_date) AS DATE) AS month, count(*) AS returns, sum(refund_amount) AS refunds
           FROM fact_returns GROUP BY 1)
SELECT s.month, s.orders, round(s.revenue) AS revenue, round(s.gross_margin) AS gross_margin,
       coalesce(r.returns, 0) AS returns, round(coalesce(r.refunds, 0)) AS refunds,
       round(100 * coalesce(r.refunds, 0) / s.revenue, 1) AS refund_pct_of_revenue
FROM s LEFT JOIN r USING (month);

SELECT * FROM monthly_kpis ORDER BY month;

-- COMMAND ----------

-- Part B · Business Analysis and Investigation
-- 7 · Refund Trends — Analyse month-over-month changes using LAG

SELECT month, revenue, refunds, refund_pct_of_revenue,
       round(refund_pct_of_revenue - lag(refund_pct_of_revenue) OVER (ORDER BY month), 1) AS change_vs_prev_month
FROM monthly_kpis ORDER BY month;

-- COMMAND ----------

-- 8 · Product Analysis — Compare return rates by subcategory
WITH sold AS (SELECT p.subcategory, CAST(date_trunc('MONTH', f.order_date) AS DATE) AS month, sum(f.quantity) AS units_sold
              FROM fact_sales f JOIN dim_product p USING (product_id) GROUP BY ALL),
     ret  AS (SELECT p.subcategory, CAST(date_trunc('MONTH', s.order_date) AS DATE) AS month, sum(r.quantity) AS units_returned
              FROM fact_returns r
              JOIN (SELECT DISTINCT order_id, order_date FROM fact_sales) s USING (order_id)   -- Group returns by the original sale month
              JOIN dim_product p USING (product_id) GROUP BY ALL)
SELECT subcategory, month, units_sold, coalesce(units_returned, 0) AS units_returned,
       round(100 * coalesce(units_returned, 0) / units_sold, 1) AS return_rate_pct
FROM sold LEFT JOIN ret USING (subcategory, month)
WHERE subcategory IN ('Headphones', 'Speakers', 'Jackets', 'Coffee Machines')
ORDER BY subcategory, month;

-- COMMAND ----------

-- 9 · Product Ranking — Identify top refunded products using QUALIFY
	
WITH product_refunds AS (
  SELECT p.category, p.product_name, p.supplier,
         count(*)                    AS returns,
         round(sum(r.refund_amount)) AS refunds
  FROM fact_returns r JOIN dim_product p USING (product_id)
  WHERE NOT r.is_orphan
  GROUP BY ALL
)
SELECT *
FROM product_refunds
QUALIFY rank() OVER (PARTITION BY category ORDER BY refunds DESC) <= 3
ORDER BY category, refunds DESC;

-- COMMAND ----------

-- 10 · Return rates — Compare P0001 returns by purchase month
-- Caution: repeated product lines can count the same return more than once.
-- For a validated rate, aggregate both sides by order_id and product_id before joining.
SELECT CAST(date_trunc('MONTH', s.order_date) AS DATE) AS month_sold,
       sum(s.quantity) AS units_sold,
       sum(coalesce(r.quantity, 0)) AS units_returned,
       round(100 * sum(coalesce(r.quantity, 0)) / sum(s.quantity), 1) AS return_rate_pct
FROM fact_sales s
LEFT JOIN (SELECT order_id, product_id, sum(quantity) AS quantity FROM fact_returns GROUP BY ALL) r USING (order_id, product_id)
WHERE s.product_id = 'P0001'
GROUP BY 1 ORDER BY 1;

-- COMMAND ----------
-- Analyse customer return reasons
SELECT reason, count(*) AS returns, round(100 * count(*) / sum(count(*)) OVER (), 1) AS pct
FROM fact_returns
WHERE product_id = 'P0001' AND return_date BETWEEN '2025-06-01' AND '2025-10-15'
GROUP BY reason ORDER BY returns DESC;

-- COMMAND ----------


-- 11 · Store Scorecard — Compare refund patterns across stores
CREATE OR REPLACE VIEW v_store_refund_scorecard COMMENT 'Per-store refund health — used by dashboard and Genie' AS
WITH sales AS (SELECT store_id, sum(net_amount) AS revenue FROM fact_sales GROUP BY 1),
     rets  AS (SELECT return_store_id AS store_id,
                      count(*)                                   AS returns,
                      sum(refund_amount)                         AS refunds,
                      sum(CAST(is_orphan AS INT))                AS orphan_refunds,
                      sum(CAST(is_cross_store AS INT))           AS cross_store_returns,
                      sum(CAST(refund_to_paid_ratio > 1.01 AS INT)) AS refunds_above_price,
                      sum(CAST(return_hour >= 19 AS INT))        AS evening_returns
               FROM fact_returns GROUP BY 1)
SELECT d.store_id, d.store_name, d.store_type, d.region,
       round(s.revenue) AS revenue, r.returns, round(r.refunds) AS refunds,
       round(100 * r.refunds / s.revenue, 1) AS refund_pct_of_revenue,
       r.orphan_refunds, r.cross_store_returns, r.refunds_above_price,
       round(100 * r.evening_returns / r.returns, 1) AS evening_pct
FROM dim_store d JOIN sales s USING (store_id) JOIN rets r USING (store_id);

SELECT * FROM v_store_refund_scorecard ORDER BY refund_pct_of_revenue DESC;

-- COMMAND ----------

-- 12 · Employee Analysis — Rank refund activity within a store
SELECT return_store_id, processed_by,
       count(*)                                         AS returns,
       round(sum(refund_amount))                        AS refunds,
       sum(CAST(is_orphan AS INT))                      AS orphan,
       round(avg(refund_to_paid_ratio), 2)              AS avg_refund_to_paid,
       round(100 * avg(CAST(is_cross_store AS INT)), 0) AS cross_store_pct,
       min(return_date)                                 AS first_seen,
       rank() OVER (PARTITION BY return_store_id ORDER BY sum(refund_amount) DESC) AS rank_in_store,
       round(100 * sum(refund_amount) / sum(sum(refund_amount)) OVER (PARTITION BY return_store_id), 1) AS pct_of_store_refunds
FROM fact_returns
WHERE return_store_id = 'S013'
GROUP BY ALL
ORDER BY refunds DESC;

-- COMMAND ----------

-- 13 · Compare defect refunds with account activity under review. The totals can overlap.
SELECT
  round(sum(CASE WHEN product_id = 'P0001' AND condition = 'defective' THEN refund_amount END))           AS defect_refunds_usd,
  round(sum(CASE WHEN processed_by = 'EMP-1313' THEN refund_amount END))                                AS suspicious_refunds_usd,
  sum(CASE WHEN processed_by = 'EMP-1313' THEN 1 END)                                                   AS suspicious_refund_count,
  round(sum(CASE WHEN processed_by = 'EMP-1313' AND is_orphan THEN refund_amount END))                  AS refunds_for_nonexistent_orders_usd
FROM fact_returns;

-- COMMAND ----------

-- 14 · Pricing Analysis — Measure the impact of uncorrected POS prices

SELECT round(sum(net_amount))        AS correct_revenue,
       round(sum(net_amount) * 100)  AS what_the_dashboard_would_have_shown,
       count(*)                      AS affected_lines
FROM fact_sales WHERE price_corrected;

-- COMMAND ----------

-- Part C · Advanced SQL Analytics
-- 15 · Window Functions — Calculate rolling averages and YTD revenue
WITH daily AS (SELECT order_date, sum(net_amount) AS revenue FROM fact_sales GROUP BY 1)
SELECT order_date, round(revenue) AS revenue,
       round(avg(revenue) OVER (ORDER BY order_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)) AS revenue_7d_avg,
       round(sum(revenue) OVER (PARTITION BY year(order_date) ORDER BY order_date))            AS revenue_ytd
FROM daily ORDER BY order_date;

-- COMMAND ----------

-- 16 · PIVOT — Compare monthly revenue across sales channels
SELECT month, round(in_store) AS in_store, round(online) AS online,
       round(100 * online / (in_store + online), 1) AS online_share_pct
FROM (
  SELECT CAST(date_trunc('MONTH', order_date) AS DATE) AS month, channel, net_amount FROM fact_sales
) PIVOT (sum(net_amount) FOR channel IN ('in_store' AS in_store, 'online' AS online))
ORDER BY month;

-- COMMAND ----------

-- 17 · ROLLUP — Generate regional subtotals and grand totals
SELECT coalesce(d.region, '∑ ALL') AS region, coalesce(d.store_type, '∑ region') AS store_type,
       round(sum(f.net_amount)) AS revenue, round(100 * sum(f.gross_margin) / sum(f.net_amount), 1) AS margin_pct
FROM fact_sales f JOIN dim_store d USING (store_id)
GROUP BY ROLLUP (d.region, d.store_type)
ORDER BY 1, 2;  
-- COMMAND ----------

-- 18 · RFM Analysis — Segment customers by purchasing behaviour
CREATE OR REPLACE TABLE customer_rfm COMMENT 'Recency / Frequency / Monetary scores per customer' AS
WITH base AS (
  SELECT customer_id,
         datediff((SELECT max(order_date) FROM fact_sales), max(order_date)) AS recency_days,
         count(DISTINCT order_id) AS frequency,
         sum(net_amount)          AS monetary
  FROM fact_sales WHERE customer_id IS NOT NULL GROUP BY 1
), scored AS (
  SELECT *, ntile(5) OVER (ORDER BY recency_days DESC) AS r,
            ntile(5) OVER (ORDER BY frequency)         AS f,
            ntile(5) OVER (ORDER BY monetary)          AS m
  FROM base
)
SELECT *, CASE WHEN r >= 4 AND f >= 4             THEN 'Champions'
               WHEN r >= 3 AND f >= 3             THEN 'Loyal'
               WHEN r >= 4 AND f <= 2             THEN 'New / promising'
               WHEN r <= 2 AND f >= 3             THEN 'At risk'
               ELSE 'Hibernating' END AS segment
FROM scored;

SELECT segment, count(*) AS customers, round(avg(monetary)) AS avg_spend, round(sum(monetary)) AS total_spend
FROM customer_rfm GROUP BY 1 ORDER BY total_spend DESC;

-- COMMAND ----------

-- 19 · Cohort retention — Recent cohorts may have incomplete follow-up months.
WITH firsts AS (SELECT customer_id, CAST(date_trunc('MONTH', min(order_date)) AS DATE) AS cohort
                FROM fact_sales WHERE customer_id IS NOT NULL GROUP BY 1),
     activity AS (SELECT DISTINCT f.customer_id, x.cohort,
                         months_between(date_trunc('MONTH', f.order_date), x.cohort) AS month_n
                  FROM fact_sales f JOIN firsts x USING (customer_id))
SELECT cohort,
       count_if(month_n = 0) AS customers,
       round(100 * count_if(month_n = 1) / count_if(month_n = 0)) AS m1_pct,
       round(100 * count_if(month_n = 2) / count_if(month_n = 0)) AS m2_pct,
       round(100 * count_if(month_n = 3) / count_if(month_n = 0)) AS m3_pct,
       round(100 * count_if(month_n = 6) / count_if(month_n = 0)) AS m6_pct
FROM activity GROUP BY cohort ORDER BY cohort;
