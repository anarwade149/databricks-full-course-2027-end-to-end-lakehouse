-- Databricks notebook source
-- 06 · Unity Catalog governance


-- COMMAND ----------
-- Set the active catalog
USE CATALOG workspace;   

-- COMMAND ----------

-- 1 · Unity Catalog — Explore the three-level namespace
SELECT current_user() AS me, current_catalog() AS catalog;

SHOW SCHEMAS LIKE 'retail*';

-- COMMAND ----------

-- 2 · Data Discovery — Explore metadata using INFORMATION_SCHEMA
SELECT table_schema, table_name, table_type, comment
FROM information_schema.tables
WHERE table_schema LIKE 'retail%'
ORDER BY table_schema, table_name;

-- COMMAND ----------

-- 3 · Data Documentation — Add comments and classification tags
COMMENT ON TABLE retail_gold.fact_returns IS 'One row per return; refund_to_paid_ratio > 1 means refunded more than was paid';
ALTER TABLE retail_gold.dim_customer ALTER COLUMN email COMMENT 'Customer email — PII';

ALTER TABLE retail_gold.dim_customer SET TAGS ('domain' = 'retail', 'contains_pii' = 'true');
ALTER TABLE retail_gold.dim_customer ALTER COLUMN email SET TAGS ('pii' = 'email');

-- COMMAND ----------
-- Verify column-level tags using INFORMATION_SCHEMA
SELECT schema_name, table_name, column_name, tag_name, tag_value
FROM information_schema.column_tags
WHERE schema_name = 'retail_gold';

-- COMMAND ----------

-- 4 · Access Control — Manage privileges using GRANT and REVOKE
-- WARNING: Skip this cell in shared workspaces. These live grants apply to all account users.
-- SELECT covers current and future Gold tables and views. The example below leaves access in place.
GRANT USE CATALOG ON CATALOG workspace         TO `account users`;
GRANT USE SCHEMA  ON SCHEMA  retail_gold       TO `account users`;
GRANT SELECT      ON SCHEMA  retail_gold       TO `account users`;

SHOW GRANTS ON SCHEMA retail_gold;

-- COMMAND ----------
-- The REVOKE example is commented out. SHOW GRANTS only lists privileges.
-- Review pre-existing grants before removing any access. USE privileges are separate.
-- REVOKE SELECT ON SCHEMA retail_gold FROM `account users`;   
SHOW GRANTS ON SCHEMA retail_gold;

-- COMMAND ----------

-- 5 · Column Masking — Protect sensitive customer information
CREATE OR REPLACE FUNCTION retail_gold.mask_email(email STRING)
RETURNS STRING
COMMENT 'Shows full email only to members of pii_readers'
RETURN CASE WHEN is_account_group_member('pii_readers') THEN email
            ELSE regexp_replace(email, '^(.)[^@]*(@.*)$', '$1***$2') END;

ALTER TABLE retail_gold.dim_customer ALTER COLUMN email SET MASK retail_gold.mask_email;

SELECT customer_id, first_name, email FROM retail_gold.dim_customer WHERE email IS NOT NULL LIMIT 5;

-- COMMAND ----------

-- 6 · Row filter — Show all regions to hq_analysts and only North to everyone else
CREATE OR REPLACE FUNCTION retail_gold.region_filter(region STRING)
RETURNS BOOLEAN
COMMENT 'HQ sees all regions; everyone else only North'
RETURN is_account_group_member('hq_analysts') OR region = 'North';

ALTER TABLE retail_gold.dim_store SET ROW FILTER retail_gold.region_filter ON (region);

SELECT region, count(*) AS stores_i_can_see FROM retail_gold.dim_store GROUP BY region;

-- COMMAND ----------

-- Remove the demo row filter and column mask. Earlier grants still apply.
ALTER TABLE retail_gold.dim_store    DROP ROW FILTER;
ALTER TABLE retail_gold.dim_customer ALTER COLUMN email DROP MASK;

SELECT region, count(*) AS stores FROM retail_gold.dim_store GROUP BY region;

-- COMMAND ----------

-- 7 · Redact employee IDs in this view. Direct access to fact_returns bypasses this view.
CREATE OR REPLACE VIEW retail_gold.v_returns_investigation
COMMENT 'Fraud evidence — employee IDs visible only to the audit team'
AS SELECT return_id, return_date, return_store_id, refund_amount, refund_to_paid_ratio, is_orphan, is_cross_store,
          CASE WHEN is_account_group_member('audit_team') THEN processed_by ELSE 'REDACTED' END AS processed_by
   FROM retail_gold.fact_returns;

SELECT processed_by, count(*) FROM retail_gold.v_returns_investigation GROUP BY 1 ORDER BY 2 DESC LIMIT 3;

-- COMMAND ----------

-- 8 · Data Lineage — Trace upstream and downstream dependencies
-- Query table lineage using system.access.table_lineage
SELECT source_table_full_name, target_table_full_name, entity_type, max(event_time) AS last_seen
FROM system.access.table_lineage
WHERE target_table_full_name LIKE 'workspace.retail_gold.%'
GROUP BY ALL
ORDER BY target_table_full_name;
