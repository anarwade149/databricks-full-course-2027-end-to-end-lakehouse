# Databricks notebook source
# 02 · Bronze: ingest raw files as Delta tables
# Retain source records and add the source path and ingestion time for tracing.
# Covers schema inference pitfalls, read_files(), COPY INTO, Auto Loader, schema hints, _rescued_data and schema evolution.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

from pyspark.sql import functions as F

# COMMAND ----------

# 1 · Inspect how mixed price formats affect schema inference
p = spark.read.json(f"{LANDING}/products/products_2025-01-01.json")
p.printSchema()
display(p.filter(~F.col("list_price").rlike(r"^[0-9.]+$")))

# COMMAND ----------

# 2 · read_files() — SQL-first exploration
display(spark.sql(f"""
  SELECT *, _metadata.file_name AS source_file
  FROM read_files('{LANDING}/stores/', format => 'csv', header => true)
"""))

# COMMAND ----------

# 3 · COPY INTO — idempotent batch loads (stores)
spark.sql(f"CREATE TABLE IF NOT EXISTS {t(BRONZE, 'stores')}")   # schemaless placeholder; COPY INTO fills the schema

copy_sql = f"""
COPY INTO {t(BRONZE, 'stores')}
FROM (SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
      FROM '{LANDING}/stores/')
FILEFORMAT = CSV
FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'true')
COPY_OPTIONS ('mergeSchema' = 'true')
"""
display(spark.sql(copy_sql))

# COMMAND ----------

display(spark.sql(copy_sql))   # run again: num_inserted_rows = 0

# COMMAND ----------

# 4 · Load new files with a separate checkpoint for each table
def autoload(source, fmt, table, schema_hints=None):
    """Incrementally ingest new files from LANDING/<source> into BRONZE.<table>."""
    def _run():
        reader = (spark.readStream.format("cloudFiles")
                  .option("cloudFiles.format", fmt)
                  .option("cloudFiles.schemaLocation", f"{CHECKPOINTS}/{table}/_schema")
                  .option("cloudFiles.inferColumnTypes", "true")
                  .option("cloudFiles.schemaEvolutionMode", "addNewColumns"))
        if fmt == "csv":
            reader = reader.option("header", "true")
        if schema_hints:
            reader = reader.option("cloudFiles.schemaHints", schema_hints)

        stream = (reader.load(f"{LANDING}/{source}")
                  .withColumn("_source_file", F.col("_metadata.file_path"))
                  .withColumn("_ingested_at", F.current_timestamp()))

        return (stream.writeStream
                .option("checkpointLocation", f"{CHECKPOINTS}/{table}/_checkpoint")
                .option("mergeSchema", "true")
                .trigger(availableNow=True)
                .toTable(t(BRONZE, table)))

    try:
        _run().awaitTermination()
    except Exception as e:
        # In addNewColumns mode, Auto Loader saves the new schema before stopping.
        # Retry once with the updated schema and the same checkpoint.
        if "UNKNOWN_FIELD" in str(e) or "UnknownFieldException" in str(e):
            print(f"{table}: new column(s) detected → schema updated, restarting stream…")
            _run().awaitTermination()
        else:
            raise
    n = spark.table(t(BRONZE, table)).count()
    print(f"{t(BRONZE, table)}: {n:,} rows")

# COMMAND ----------

autoload("products",  "json", "products",  schema_hints="list_price DOUBLE, unit_cost DOUBLE, launched_date DATE")
autoload("customers", "csv",  "customers", schema_hints="customer_id STRING, signup_date STRING, phone STRING")
autoload("orders",    "json", "orders")
autoload("returns",   "csv",  "returns",   schema_hints="refund_amount DOUBLE, quantity INT")

# COMMAND ----------

# _rescued_data caught the bad prices instead of corrupting the column
display(spark.table(t(BRONZE, "products")).filter("_rescued_data IS NOT NULL")
        .select("product_id", "product_name", "list_price", "_rescued_data"))

# COMMAND ----------

# Lineage: rows per source file
display(spark.table(t(BRONZE, "orders"))
        .groupBy(F.element_at(F.split("_source_file", "/"), -1).alias("file"))
        .count().orderBy("file"))

# COMMAND ----------

# 5 · Rerun Auto Loader and count new order rows
before = spark.table(t(BRONZE, "orders")).count()
autoload("orders", "json", "orders")
print("New rows this run:", spark.table(t(BRONZE, "orders")).count() - before)

# COMMAND ----------

# 6 · Inspect Delta versions and write metrics for Bronze orders

display(spark.sql(f"DESCRIBE HISTORY {t(BRONZE, 'orders')}").select("version", "timestamp", "operation", "operationMetrics"))

# COMMAND ----------

# 7 · Schema evolution — January orders introduce promo_code
# During the first walkthrough, run 00 once with incremental_1 now, then resume here.
# Skip that manual step during a job run. Older orders have NULL in the new column.
for src, fmt, tbl, hints in [("products", "json", "products", "list_price DOUBLE, unit_cost DOUBLE, launched_date DATE"),
                             ("customers", "csv", "customers", "customer_id STRING, signup_date STRING, phone STRING"),
                             ("orders", "json", "orders", None),
                             ("returns", "csv", "returns", "refund_amount DOUBLE, quantity INT")]:
    autoload(src, fmt, tbl, hints)

# COMMAND ----------

if "promo_code" in spark.table(t(BRONZE, "orders")).columns:
    display(spark.table(t(BRONZE, "orders")).groupBy(F.substring("order_ts", 1, 7).alias("month"))
            .agg(F.count("*").alias("orders"), F.count("promo_code").alias("with_promo")).orderBy("month"))
else:
    print("No promo_code yet — run 00 with mode=incremental_1 first.")
