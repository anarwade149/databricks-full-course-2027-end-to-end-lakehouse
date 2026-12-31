-- Databricks notebook source
-- 09 · AI/BI dashboard, Genie and AI functions

-- COMMAND ----------

-- Set the active catalog and schema
USE CATALOG workspace;   
USE SCHEMA retail_gold;

-- COMMAND ----------

-- Part A · Copy each SELECT into a separate dashboard dataset. Do not run this entire file as SQL.
-- 1 · Monthly KPIs — Track revenue, margin and refunds
SELECT month, orders, revenue, gross_margin, returns, refunds, refund_pct_of_revenue
FROM workspace.retail_gold.monthly_kpis ORDER BY month;

-- COMMAND ----------

-- 2 · Store Scorecard — Compare refund performance across stores
SELECT * FROM workspace.retail_gold.v_store_refund_scorecard;

-- COMMAND ----------

-- 3 · P0001 return rate by purchase month
-- Repeated sales lines can multiply returned units. Validate at order and product level before publishing.
SELECT CAST(date_trunc('MONTH', s.order_date) AS DATE) AS month_sold,
       sum(s.quantity) AS units_sold,
       sum(coalesce(r.qty, 0)) AS units_returned,
       round(100 * sum(coalesce(r.qty, 0)) / sum(s.quantity), 1) AS return_rate_pct
FROM workspace.retail_gold.fact_sales s
LEFT JOIN (SELECT order_id, product_id, sum(quantity) AS qty FROM workspace.retail_gold.fact_returns GROUP BY ALL) r USING (order_id, product_id)
WHERE s.product_id = 'P0001'
GROUP BY 1 ORDER BY 1;

-- COMMAND ----------

-- 4 · Employee Analysis — Monitor refund activity by employee
SELECT return_store_id, processed_by, count(*) AS returns, round(sum(refund_amount)) AS refunds,
       round(avg(refund_to_paid_ratio), 2) AS avg_refund_to_paid, sum(CAST(is_orphan AS INT)) AS orphan_refunds
FROM workspace.retail_gold.fact_returns
GROUP BY ALL
HAVING count(*) >= 20
ORDER BY refunds DESC
LIMIT 25;

-- COMMAND ----------

-- Part B · Use the natural-language prompt at the end in Genie, outside the SQL editor.

-- Part C · AI Functions in Databricks SQL

-- 5 · AI_CLASSIFY — Categorise customer return reasons
SELECT reason,
       count(*) AS returns,
       ai_classify(reason, ARRAY('product defect', 'size or fit', 'changed mind', 'damaged in transit', 'price', 'other')) AS reason_category
FROM fact_returns
GROUP BY reason              -- Group identical return reasons before classification
ORDER BY returns DESC;

-- COMMAND ----------

-- 6 · AI_QUERY — Optional summary. The next line contains a stray 09 before SELECT.
-- Correct that prefix before running this statement alone. Check endpoint availability first.
09SELECT ai_query(
  'databricks-meta-llama-3-3-70b-instruct',
  concat('You are a retail analyst. In 4 short bullet points, summarise these findings for a CFO: ',
         to_json(collect_list(named_struct('store', store_name, 'refund_pct', refund_pct_of_revenue,
                                           'orphan_refunds', orphan_refunds, 'refunds_above_price', refunds_above_price))))
) AS cfo_summary
FROM v_store_refund_scorecard;


-- Genie prompt only. Stop SQL execution above this line.
Recalculate the product return rate for August 2025.
Aggregate sales and returns separately by order_id and product_id before joining them.
Use a LEFT JOIN to retain products sold without returns. Include subsequent returns associated with August purchases.
Show product name, units sold, units returned and return rate, sorted by return rate descending.

