# Databricks notebook source
# 03 · Silver: clean, conform, deduplicate
# Use business keys for deduplication and keep separate versions of tracked customer changes.
# Covers deduplication with window functions, quarantine, the POS cents-bug fix, MERGE upserts, SCD Type 2 and Delta constraints.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

from pyspark.sql import functions as F, Window as W
from delta.tables import DeltaTable

# Insert new keys and update existing rows when their business values change.
def upsert(df, table, keys):
    """MERGE df into SILVER.<table> on keys. Only rewrites rows whose content actually changed."""
    name = t(SILVER, table)
    cols = [c for c in df.columns if not c.startswith("_")]
    df = df.withColumn("_hash", F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("∅")) for c in cols]), 256))
    if not spark.catalog.tableExists(name):
        df.write.saveAsTable(name)
        print(f"🆕 created {name}: {df.count():,} rows")
        return
    cond = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    (DeltaTable.forName(spark, name).alias("t")
        .merge(df.alias("s"), cond)
        .whenMatchedUpdateAll(condition="t._hash <> s._hash")
        .whenNotMatchedInsertAll()
        .execute())
    # The printed "unchanged" metric counts rows copied during rewrites, not every unchanged row.
    m = spark.sql(f"DESCRIBE HISTORY {name} LIMIT 1").select("operationMetrics").first()[0]
    print(f"🔀 merged {name}: inserted={m.get('numTargetRowsInserted')} updated={m.get('numTargetRowsUpdated')} unchanged={m.get('numTargetRowsCopied', '–')}")

# COMMAND ----------

# 1 · Stores — Standardise dates and remove duplicates
stores = (spark.table(t(BRONZE, "stores"))
          .select("store_id", "store_name", "city", "region", "store_type", F.col("opened_date").cast("date").alias("opened_date"))
          .dropDuplicates(["store_id"]))
upsert(stores, "stores", ["store_id"])

# COMMAND ----------

# 2 · Products — Recover rescued prices and retain the latest records

bp = spark.table(t(BRONZE, "products"))
w_latest = W.partitionBy("product_id").orderBy(F.desc("_ingested_at"))

products = (bp
    .withColumn("list_price", F.expr("""coalesce(list_price,
        try_cast(replace(get_json_object(_rescued_data, '$.list_price'), '$', '') AS DOUBLE))"""))
    .withColumn("category", F.coalesce("category", F.lit("Unknown")))
    .withColumn("rn", F.row_number().over(w_latest)).filter("rn = 1")          # Tied ingestion times leave the selected version unspecified.
    .select("product_id", "sku", "product_name", "category", "subcategory", "brand", "supplier",
            "unit_cost", "list_price", "launched_date"))

display(products.filter("product_id IN ('P0031','P0078') OR category = 'Unknown'"))
upsert(products, "products", ["product_id"])

# COMMAND ----------

# 3 · Customers — Profile, clean and standardise customer data


bc = spark.table(t(BRONZE, "customers"))

display(bc.select(
    F.count("*").alias("rows"),
    F.countDistinct("customer_id").alias("distinct_ids"),
    F.sum(F.col("customer_id").isNull().cast("int")).alias("missing_id"),
    F.sum((~F.col("email").rlike("@.+\\.")).cast("int")).alias("bad_email"),
    F.sum(F.col("signup_date").contains("/").cast("int")).alias("mmddyyyy_dates")))
display(bc.groupBy("country").count().orderBy(F.desc("count")))

# COMMAND ----------

# Quarantine customer records with missing IDs


quarantine = bc.filter("customer_id IS NULL").withColumn("_reason", F.lit("missing customer_id"))
quarantine.write.mode("overwrite").saveAsTable(t(SILVER, "customers_quarantine"))
print("quarantined:", quarantine.count())

# COMMAND ----------
# Clean emails, country codes and dates, then keep the latest row per customer
c = F.lower(F.trim("country"))
EMAIL_RE = r"^[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}$"
w_cust = W.partitionBy("customer_id").orderBy(F.desc("updated_at"), F.desc("_ingested_at"))

customers_clean = (bc.filter("customer_id IS NOT NULL")
    .withColumn("email", F.lower(F.trim("email")))
    .withColumn("email", F.when(F.col("email").rlike(EMAIL_RE), F.col("email")))
    .withColumn("country", F.when(c.isin("us", "usa", "united states"), "US")
                            .when(c.isin("ca", "canada"), "CA")
                            .when(c.isin("mx", "mexico"), "MX"))
    .withColumn("signup_date", F.expr("CAST(coalesce(try_to_timestamp(signup_date, 'yyyy-MM-dd'), "
                                      "try_to_timestamp(signup_date, 'MM/dd/yyyy')) AS DATE)"))
    .withColumn("updated_at", F.col("updated_at").cast("timestamp"))
    .withColumn("rn", F.row_number().over(w_cust)).filter("rn = 1").drop("rn")
    .select("customer_id", "first_name", "last_name", "email", "phone", "city", "country",
            "signup_date", "loyalty_tier", "updated_at"))

print("bronze rows:", bc.count(), "→ silver customers:", customers_clean.count())
display(customers_clean.groupBy("country").count())

# COMMAND ----------

# 4 · SCD Type 2 — Track changes between the latest snapshots processed by successive runs


spark.sql(f"""
CREATE TABLE IF NOT EXISTS {t(SILVER, 'customers_scd2')} (
  customer_id STRING NOT NULL, first_name STRING, last_name STRING, email STRING, phone STRING,
  city STRING, country STRING, signup_date DATE, loyalty_tier STRING,
  row_hash STRING, valid_from TIMESTAMP, valid_to TIMESTAMP, is_current BOOLEAN)
COMMENT 'Customer dimension with full history (SCD Type 2)'
""")

# The hash tracks email, city, country and loyalty tier. Load each snapshot separately to retain intermediate versions.

(customers_clean
   .withColumn("row_hash", F.sha2(F.concat_ws("||", *[F.coalesce(F.col(x), F.lit("∅")) for x in ["email", "city", "country", "loyalty_tier"]]), 256))
   .createOrReplaceTempView("customer_updates"))

display(spark.sql(f"""
MERGE INTO {t(SILVER, 'customers_scd2')} AS t
USING (
  SELECT u.customer_id AS merge_key, u.* FROM customer_updates u         -- 1) expire / brand-new customers
  UNION ALL
  SELECT NULL AS merge_key, u.* FROM customer_updates u                  -- 2) new version of changed customers
  JOIN {t(SILVER, 'customers_scd2')} c
    ON u.customer_id = c.customer_id AND c.is_current AND u.row_hash <> c.row_hash
) AS s
ON t.customer_id = s.merge_key AND t.is_current
WHEN MATCHED AND t.row_hash <> s.row_hash THEN
  UPDATE SET is_current = false, valid_to = s.updated_at
WHEN NOT MATCHED THEN
  INSERT (customer_id, first_name, last_name, email, phone, city, country, signup_date, loyalty_tier,
          row_hash, valid_from, valid_to, is_current)
  VALUES (s.customer_id, s.first_name, s.last_name, s.email, s.phone, s.city, s.country, s.signup_date, s.loyalty_tier,
          s.row_hash, s.updated_at, NULL, true)
"""))

# COMMAND ----------

display(spark.sql(f"""
  SELECT customer_id, city, loyalty_tier, valid_from, valid_to, is_current
  FROM {t(SILVER, 'customers_scd2')}
  WHERE customer_id IN (SELECT customer_id FROM {t(SILVER, 'customers_scd2')} GROUP BY 1 HAVING count(*) > 1)
  ORDER BY customer_id, valid_from LIMIT 20"""))

# COMMAND ----------

# 5 · Orders — Deduplicate orders by order ID

bo = spark.table(t(BRONZE, "orders"))
promo = F.col("promo_code") if "promo_code" in bo.columns else F.lit(None).cast("string")   # column only exists after 2026 batches
w_first = W.partitionBy("order_id").orderBy("_ingested_at", "_source_file")

orders_dedup = (bo.withColumn("rn", F.row_number().over(w_first)).filter("rn = 1").drop("rn")
                  .withColumn("promo_code", promo)
                  .withColumn("order_ts", F.to_timestamp("order_ts")))

print("bronze:", bo.count(), "→ deduped:", orders_dedup.count())

orders = orders_dedup.select("order_id", "customer_id", "store_id", "order_ts", F.to_date("order_ts").alias("order_date"),
                             "channel", "payment_method", "status", "pos_version", "promo_code")
upsert(orders, "orders", ["order_id"])

# COMMAND ----------

# 6 · Order Lines — Detect and correct pricing errors
raw_lines = (orders_dedup
    .select("order_id", "store_id", "order_ts", "pos_version", F.explode("items").alias("i"))
    .select("order_id", "store_id", "order_ts", "pos_version", "i.line_no", "i.product_id", "i.quantity", "i.unit_price", "i.discount_pct")
    .join(spark.table(t(SILVER, "products")).select("product_id", "list_price"), "product_id", "left")
    .withColumn("price_ratio", F.round(F.col("unit_price") / F.col("list_price"), 1)))

display(raw_lines.filter("price_ratio > 5")
        .groupBy("store_id", "pos_version", F.to_date("order_ts").alias("day"))
        .agg(F.count("*").alias("lines"), F.round(F.avg("price_ratio")).alias("avg_ratio"))
        .orderBy("day"))

# COMMAND ----------

order_items = (raw_lines
    .withColumn("price_corrected", (F.col("pos_version") == "v2") & (F.col("price_ratio") > 20))
    .withColumn("unit_price", F.when(F.col("price_corrected"), F.round(F.col("unit_price") / 100, 2)).otherwise(F.col("unit_price")))
    .withColumn("net_amount", F.round(F.col("quantity") * F.col("unit_price") * (1 - F.col("discount_pct") / 100), 2))
    .select("order_id", F.col("line_no").cast("int"), "product_id", F.col("quantity").cast("int"),
            "unit_price", F.col("discount_pct").cast("int"), "net_amount", "price_corrected"))

upsert(order_items, "order_items", ["order_id", "line_no"])
print("lines corrected:", spark.table(t(SILVER, "order_items")).filter("price_corrected").count())

# COMMAND ----------

# 7 · Returns — Identify refunds without matching orders

br = spark.table(t(BRONZE, "returns"))
known_orders = spark.table(t(SILVER, "orders")).select("order_id").withColumn("_known", F.lit(True))

returns = (br.dropDuplicates(["return_id"])
    .withColumn("return_ts", F.to_timestamp("return_ts"))
    .join(known_orders, "order_id", "left")
    .withColumn("is_orphan", F.col("_known").isNull())
    .select("return_id", "order_id", "product_id", "return_ts", F.to_date("return_ts").alias("return_date"),
            "return_store_id", "quantity", "refund_amount", "reason", "condition", "processed_by", "is_orphan"))

upsert(returns, "returns", ["return_id"])
display(spark.table(t(SILVER, "returns")).groupBy("is_orphan").count())

# COMMAND ----------

# 8 · Delta Constraints — Enforce data quality rules

for table, name, rule in [("order_items", "positive_quantity", "quantity > 0"),
                          ("order_items", "sane_price",        "unit_price BETWEEN 0 AND 5000"),
                          ("returns",     "positive_refund",   "refund_amount >= 0")]:
    try:
        spark.sql(f"ALTER TABLE {t(SILVER, table)} ADD CONSTRAINT {name} CHECK ({rule})")
        print(f"🔒 {table}.{name}: {rule}")
    except Exception as e:
        print(f"ℹ️ {table}.{name} already exists" if "already exists" in str(e).lower() else e)

spark.sql(f"ALTER TABLE {t(SILVER, 'orders')} ALTER COLUMN order_id SET NOT NULL")

# COMMAND ----------

try:   # Expect sane_price to reject this test row. Check constraint creation first.
    spark.sql(f"INSERT INTO {t(SILVER, 'order_items')} (order_id, line_no, product_id, quantity, unit_price, discount_pct, net_amount, price_corrected) "
              "VALUES ('OTEST', 1, 'P0001', 1, 19900, 0, 19900, false)")
except Exception as e:
    print("Rejected by Delta:", str(e).split("\n")[0][:200])

# COMMAND ----------

# 9 · Silver Scorecard — Validate record counts across Silver tables

display(spark.sql(f"""
SELECT 'stores' AS table, count(*) AS rows FROM {t(SILVER,'stores')} UNION ALL
SELECT 'products', count(*) FROM {t(SILVER,'products')} UNION ALL
SELECT 'customers (current)', count(*) FROM {t(SILVER,'customers_scd2')} WHERE is_current UNION ALL
SELECT 'customers (all versions)', count(*) FROM {t(SILVER,'customers_scd2')} UNION ALL
SELECT 'customers quarantined', count(*) FROM {t(SILVER,'customers_quarantine')} UNION ALL
SELECT 'orders', count(*) FROM {t(SILVER,'orders')} UNION ALL
SELECT 'order_items', count(*) FROM {t(SILVER,'order_items')} UNION ALL
SELECT 'returns', count(*) FROM {t(SILVER,'returns')} UNION ALL
SELECT 'returns: orphan', count(*) FROM {t(SILVER,'returns')} WHERE is_orphan
"""))
