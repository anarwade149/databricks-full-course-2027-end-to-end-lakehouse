# Databricks notebook source
# 07 · Lakeflow Declarative Pipelines — Add this source to a pipeline targeting retail_pipeline.
# Use a separate schema so you can compare these results with the notebook tables.

# Import libraries and configure the landing path
from pyspark import pipelines as dp
from pyspark.sql import functions as F

LANDING = spark.conf.get("landing_path", "/Volumes/workspace/retail_raw/landing")

# Reusable Auto Loader function for incremental ingestion
def auto_loader(folder, fmt, hints=None):
    r = (spark.readStream.format("cloudFiles")
         .option("cloudFiles.format", fmt)
         .option("cloudFiles.inferColumnTypes", "true"))
    if fmt == "csv":
        r = r.option("header", "true")
    if hints:
        r = r.option("cloudFiles.schemaHints", hints)
    return (r.load(f"{LANDING}/{folder}")
             .withColumn("_source_file", F.col("_metadata.file_path"))
             .withColumn("_ingested_at", F.current_timestamp()))

# COMMAND ----------

# 1 · Bronze — Ingest raw files into streaming tables
@dp.table(name="bronze_orders", comment="Raw in-store and online orders")
def bronze_orders():
    return auto_loader("orders", "json")

@dp.table(name="bronze_customers", comment="Raw CRM customer exports")
def bronze_customers():
    return auto_loader("customers", "csv", "customer_id STRING, signup_date STRING, phone STRING")

@dp.table(name="bronze_products", comment="Raw product catalogue")
def bronze_products():
    return auto_loader("products", "json", "list_price DOUBLE, unit_cost DOUBLE")

@dp.table(name="bronze_returns", comment="Raw customer return transactions")
def bronze_returns():
    return auto_loader("returns", "csv", "refund_amount DOUBLE, quantity INT")

# COMMAND ----------

# 2 · Silver Orders — Validate and deduplicate transactions

@dp.table(name="silver_orders", comment="Validated and deduplicated orders")
@dp.expect_or_drop("valid_order_id", "order_id IS NOT NULL")
@dp.expect("known_customer_or_guest", "customer_id IS NOT NULL OR channel = 'in_store'")
def silver_orders():
    return (spark.readStream.table("bronze_orders")
            .withColumn("order_ts", F.to_timestamp("order_ts"))
            .dropDuplicates(["order_id"]))                         # the re-sent August file disappears here

# 3 · Drop nonpositive quantities and correct only v2 prices above 3,000
# The raw price expectation records violations. The threshold can miss smaller errors.
@dp.table(name="silver_order_items", comment="Order lines with price validation and corrections")
@dp.expect("raw_price_plausible", "raw_unit_price <= 3000")       
@dp.expect_or_drop("positive_quantity", "quantity > 0")
def silver_order_items():
    return (spark.readStream.table("silver_orders")
            .select("order_id", "store_id", "order_ts", "pos_version", F.explode("items").alias("i"))
            .select("order_id", "store_id", "order_ts", "pos_version", "i.line_no", "i.product_id", "i.quantity",
                    "i.discount_pct", F.col("i.unit_price").alias("raw_unit_price"))
            .withColumn("unit_price", F.when((F.col("pos_version") == "v2") & (F.col("raw_unit_price") > 3000),
                                             F.round(F.col("raw_unit_price") / 100, 2)).otherwise(F.col("raw_unit_price")))
            .withColumn("net_amount", F.round(F.col("quantity") * F.col("unit_price") * (1 - F.col("discount_pct") / 100), 2)))

# 4 · Returns — Validate and deduplicate refund records
@dp.table(name="silver_returns", comment="Validated and deduplicated returns")
@dp.expect_or_drop("valid_return_id", "return_id IS NOT NULL")
@dp.expect("refund_not_negative", "refund_amount >= 0")
def silver_returns():
    return (spark.readStream.table("bronze_returns")
            .withColumn("return_ts", F.to_timestamp("return_ts"))
            .dropDuplicates(["return_id"]))

# 5 · Products — Retain the latest record using a materialized view
@dp.materialized_view(name="silver_products", comment="Latest version of each product")
def silver_products():
    from pyspark.sql import Window as W
    return (spark.read.table("bronze_products")
            .withColumn("category", F.coalesce("category", F.lit("Unknown")))
            .withColumn("rn", F.row_number().over(W.partitionBy("product_id").orderBy(F.desc("_ingested_at"))))
            .filter("rn = 1").drop("rn", "_rescued_data"))

# COMMAND ----------

# 6 · Customers — Clean and standardise customer data
@dp.table(name="silver_customers_clean", comment="Standardised customer records")
@dp.expect_or_drop("has_customer_id", "customer_id IS NOT NULL")
def silver_customers_clean():
    c = F.lower(F.trim("country"))
    return (spark.readStream.table("bronze_customers")
            .withColumn("email", F.lower(F.trim("email")))
            .withColumn("country", F.when(c.isin("us", "usa", "united states"), "US").when(c.isin("ca", "canada"), "CA")
                                    .when(c.isin("mx", "mexico"), "MX"))
            .withColumn("updated_at", F.col("updated_at").cast("timestamp"))
            .dropDuplicates(["customer_id", "updated_at"]))

# 7 · AUTO CDC — Maintain customer history using SCD Type 2
dp.create_streaming_table("silver_customers_scd2", comment="Customer history (SCD2) maintained by AUTO CDC")

dp.create_auto_cdc_flow(
    target="silver_customers_scd2",
    source="silver_customers_clean",
    keys=["customer_id"],
    sequence_by=F.col("updated_at"),
    stored_as_scd_type=2,
    track_history_column_list=["city", "loyalty_tier", "email", "country"],
)

# COMMAND ----------

# 8 · Store scorecard — Revenue includes every order status, unlike completed sales in 05.
@dp.materialized_view(name="gold_store_refund_scorecard", comment="Store-level revenue and refund metrics")
def gold_store_refund_scorecard():
    sales = (spark.read.table("silver_order_items").groupBy("store_id")
             .agg(F.sum("net_amount").alias("revenue")))
    orders = spark.read.table("silver_orders").select("order_id").withColumn("_known", F.lit(1))
    rets = (spark.read.table("silver_returns").join(orders, "order_id", "left")
            .groupBy(F.col("return_store_id").alias("store_id"))
            .agg(F.count("*").alias("returns"), F.sum("refund_amount").alias("refunds"),
                 F.sum(F.col("_known").isNull().cast("int")).alias("orphan_refunds"),
                 F.sum((F.hour("return_ts") >= 19).cast("int")).alias("evening_returns")))
    return (sales.join(rets, "store_id")
            .withColumn("refund_pct_of_revenue", F.round(100 * F.col("refunds") / F.col("revenue"), 1)))

# 9 · Product return rates by sale month
# Repeated order lines can multiply returned units. Compare with totals grouped on both sides first.
@dp.materialized_view(name="gold_product_return_rate", comment="Product return rates by month of sale")
def gold_product_return_rate():
    items = spark.read.table("silver_order_items")
    rets = spark.read.table("silver_returns").groupBy("order_id", "product_id").agg(F.sum("quantity").alias("units_returned"))
    return (items.join(rets, ["order_id", "product_id"], "left")
            .join(spark.read.table("silver_products").select("product_id", "product_name", "supplier"), "product_id", "left")
            .groupBy("product_id", "product_name", "supplier", F.date_trunc("month", "order_ts").alias("month_sold"))
            .agg(F.sum("quantity").alias("units_sold"), F.sum(F.coalesce("units_returned", F.lit(0))).alias("units_returned"))
            .withColumn("return_rate_pct", F.round(100 * F.col("units_returned") / F.col("units_sold"), 1)))

# Optional SQL Editor query after a pipeline update. Filter by flow to isolate a specific table.
#   SELECT timestamp, details:flow_progress.data_quality.expectations
#   FROM event_log(TABLE(workspace.retail_pipeline.silver_order_items))
#   WHERE event_type = 'flow_progress' AND details:flow_progress.data_quality IS NOT NULL
#   ORDER BY timestamp DESC;
