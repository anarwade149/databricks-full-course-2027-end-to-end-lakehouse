# Databricks notebook source
# 01 · Spark essentials
# DataFrames, transformations vs actions (lazy evaluation), query plans, nested JSON,
# Python <-> SQL in one notebook, partitions, shuffles and broadcast joins.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

# 1 · Your first DataFrame
from pyspark.sql import functions as F

print("Spark version:", spark.version)

df = spark.range(1, 1_000_001).withColumn("is_even", F.col("id") % 2 == 0)
df.printSchema()
display(df.limit(5))

# COMMAND ----------

# 2 · Lazy evaluation: transformations vs actions
import time

t0 = time.time()
plan = (df.filter("is_even")
          .withColumn("squared", F.col("id") * F.col("id"))
          .filter(F.col("id") > 500_000))
print(f"Transformations took {time.time() - t0:.4f}s  ← nothing ran yet")

t0 = time.time()
print("Rows:", plan.count())
print(f"Action took {time.time() - t0:.2f}s  ← now Spark did the work")

# COMMAND ----------

# Read the plan
plan.explain("formatted")

# COMMAND ----------

# 3 · Read the generated 2025 orders, including the August resend
orders_raw = spark.read.json(f"{LANDING}/orders/orders_2025-*.json")
orders_raw.printSchema()
display(orders_raw.limit(5))

# COMMAND ----------

# 4 · Core transformations
lines = (orders_raw
         .withColumn("order_ts", F.to_timestamp("order_ts"))
         .withColumn("item", F.explode("items"))               # 1 order → N lines
         .select("order_id", "store_id", "channel", "order_ts",
                 "item.product_id", "item.quantity", "item.unit_price", "item.discount_pct")
         .withColumn("line_amount", F.round(F.col("quantity") * F.col("unit_price") * (1 - F.col("discount_pct") / 100), 2)))

print("orders:", orders_raw.count(), " | order lines:", lines.count())
display(lines.limit(10))

# COMMAND ----------

# These raw totals include repeated lines, all order statuses and uncorrected prices.
monthly = (lines
           .groupBy(F.date_trunc("month", "order_ts").alias("month"), "channel")
           .agg(F.countDistinct("order_id").alias("orders"),
                F.round(F.sum("line_amount"), 0).alias("revenue"))
           .orderBy("month"))
display(monthly)   # click "+" → Visualization → Line chart: month × revenue, grouped by channel

# COMMAND ----------

display(lines.filter(F.month("order_ts") == 3)
             .groupBy("store_id").agg(F.round(F.sum("line_amount")).alias("revenue"), F.max("unit_price").alias("max_unit_price"))
             .orderBy(F.desc("revenue")))

# COMMAND ----------

# 5 · Python ↔ SQL: same engine, your choice of language
lines.createOrReplaceTempView("v_lines")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT channel,
# MAGIC        COUNT(DISTINCT order_id)      AS orders,
# MAGIC        ROUND(SUM(line_amount), 0)    AS revenue,
# MAGIC        ROUND(AVG(line_amount), 2)    AS avg_line
# MAGIC FROM v_lines
# MAGIC GROUP BY channel

# COMMAND ----------

# The result of a %sql cell is available in Python as `_sqldf`
display(_sqldf)

# COMMAND ----------

# 6 · Partitions & shuffles in one picture
display(lines.groupBy(F.spark_partition_id().alias("partition")).count().orderBy("partition"))

# COMMAND ----------

lines.groupBy("store_id").count().explain()   # look for "Exchange" = shuffle

# COMMAND ----------

# 7 · Joins (and why small tables get broadcast)
# Run before the incremental batches. Multiple product versions can duplicate sales lines in this join.
products_raw = spark.read.json(f"{LANDING}/products/")
joined = lines.join(products_raw.select("product_id", "product_name", "subcategory"), "product_id", "left")
joined.explain()   # Check whether Spark chose BroadcastHashJoin for the small product dataset.
display(joined.groupBy("subcategory").agg(F.round(F.sum("line_amount")).alias("revenue")).orderBy(F.desc("revenue")))
