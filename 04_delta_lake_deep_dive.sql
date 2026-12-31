-- Databricks notebook source
-- 04 · Delta Lake deep dive
-- A Delta table = Parquet files + a transaction log (_delta_log) with one numbered commit per change.
-- Covers history, time travel, RESTORE, schema enforcement vs evolution, Change Data Feed,
-- liquid clustering + OPTIMIZE, VACUUM and clones. Everything runs on a sandbox copy.

-- COMMAND ----------

USE CATALOG workspace;   -- change if your catalog differs (see _config)
USE SCHEMA retail_silver;

-- COMMAND ----------

-- 1 · Build lab_sales and make a shallow clone for comparison
-- This lab replaces and drops both tables. Use an isolated schema and run one cell at a time.
-- All mutations below target lab_sales. The clone is only used for the initial count.
CREATE OR REPLACE TABLE lab_sales
CLUSTER BY (order_date)
AS SELECT i.*, o.order_date, o.store_id, o.channel
   FROM order_items i JOIN orders o USING (order_id);

CREATE OR REPLACE TABLE lab_sales_dev SHALLOW CLONE lab_sales;

SELECT count(*) AS rows FROM lab_sales_dev;

-- COMMAND ----------

-- 2 · Table Metadata — Inspect storage and file details
DESCRIBE DETAIL lab_sales;   -- format, numFiles, sizeInBytes, clusteringColumns, location

-- COMMAND ----------

-- 3 · Transaction History — Track changes and table versions
UPDATE lab_sales SET discount_pct = 50 WHERE product_id = 'P0001' AND order_date = '2025-12-24';
DELETE FROM lab_sales WHERE channel = 'online' AND order_date = '2025-01-01';

DESCRIBE HISTORY lab_sales;

-- COMMAND ----------

-- 4 · Simulate an accidental data deletion
DELETE FROM lab_sales WHERE order_date >= '2025-01-01';

SELECT count(*) AS rows_left FROM lab_sales;

-- COMMAND ----------

-- 5 · Time travel — Check versions 0, 1 and 2 against DESCRIBE HISTORY before querying or restoring
SELECT 'now' AS version, count(*) AS rows FROM lab_sales
UNION ALL
SELECT 'v0 (created)', count(*) FROM lab_sales VERSION AS OF 0
UNION ALL
SELECT 'v2 (before disaster)', count(*) FROM lab_sales VERSION AS OF 2;

-- COMMAND ----------

-- Compare versions to identify updated records
SELECT order_id, line_no, discount_pct FROM lab_sales VERSION AS OF 1 WHERE product_id = 'P0001' AND order_date = '2025-12-24'
EXCEPT
SELECT order_id, line_no, discount_pct FROM lab_sales VERSION AS OF 0 WHERE product_id = 'P0001' AND order_date = '2025-12-24';

-- COMMAND ----------

-- 6 · RESTORE — Recover accidentally deleted data
RESTORE TABLE lab_sales TO VERSION AS OF 2;

SELECT count(*) AS rows_back FROM lab_sales;

-- COMMAND ----------

DESCRIBE HISTORY lab_sales;

-- COMMAND ----------

-- 7 · Schema enforcement — The first insert should fail because loyalty_points does not exist yet.
-- Confirm the missing-column error, then continue with the next cell.

INSERT INTO lab_sales (order_id, line_no, product_id, quantity, unit_price, discount_pct, net_amount, price_corrected,
                       order_date, store_id, channel, loyalty_points)
VALUES ('OX', 1, 'P0001', 1, 199.0, 0, 199.0, false, current_date(), 'S001', 'in_store', 10);

-- COMMAND ----------

-- Schema Evolution — Add a new column and retry the insert
ALTER TABLE lab_sales ADD COLUMN loyalty_points INT COMMENT 'Points earned on this line';

INSERT INTO lab_sales (order_id, line_no, product_id, quantity, unit_price, discount_pct, net_amount, price_corrected,
                       order_date, store_id, channel, loyalty_points)
VALUES ('OX', 1, 'P0001', 1, 199.0, 0, 199.0, false, current_date(), 'S001', 'in_store', 10);

SELECT * FROM lab_sales WHERE order_id = 'OX';

-- COMMAND ----------

-- 8 · Change Data Feed — Capture row-level changes
ALTER TABLE lab_sales SET TBLPROPERTIES (delta.enableChangeDataFeed = true);

UPDATE lab_sales SET unit_price = 179.0, net_amount = 179.0 WHERE order_id = 'OX';
DELETE FROM lab_sales WHERE order_id = 'OX';

-- COMMAND ----------

-- Check DESCRIBE HISTORY first. Replace 8 with the version of the UPDATE for order OX if it differs.

SELECT _change_type, _commit_version, order_id, unit_price
FROM table_changes('lab_sales', 8)
ORDER BY _commit_version, _change_type;

-- COMMAND ----------

-- 9 · Liquid Clustering — Optimise data layout with OPTIMIZE
ALTER TABLE lab_sales CLUSTER BY (order_date, store_id);

OPTIMIZE lab_sales;

DESCRIBE DETAIL lab_sales;   -- check numFiles and clusteringColumns

-- COMMAND ----------

-- Data skipping — Open the query profile to inspect files read and pruned.
SELECT store_id, round(sum(net_amount)) AS revenue
FROM lab_sales
WHERE order_date BETWEEN '2025-03-10' AND '2025-03-23' AND store_id = 'S007'
GROUP BY store_id;

-- COMMAND ----------

-- 10 · VACUUM — Preview obsolete files eligible for deletion
VACUUM lab_sales DRY RUN;   -- lists what *would* be deleted (likely nothing yet: all files < 7 days old)

-- COMMAND ----------

-- 11 · Cleanup — Remove the sandbox tables
DROP TABLE IF EXISTS lab_sales_dev;
DROP TABLE IF EXISTS lab_sales;
-- For a recently dropped managed table, check whether UNDROP TABLE lab_sales is still available.
