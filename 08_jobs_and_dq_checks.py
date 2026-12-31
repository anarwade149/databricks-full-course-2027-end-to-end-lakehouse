# Databricks notebook source
# 08 · Check Gold data after publication. A failed check does not roll back Gold writes.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------
# Import libraries and initialise quality check results
from pyspark.sql import functions as F
from datetime import datetime

run_ts = datetime.utcnow()
results = []

# Reusable function to evaluate and record data quality checks
def check(name, severity, passed, detail):
    results.append((run_ts, name, severity, bool(passed), str(detail)))
    print(f"{'✅' if passed else ('❌' if severity == 'error' else '⚠️')} [{severity}] {name}: {detail}")

g = lambda x: t(GOLD, x)


# COMMAND ----------

# 1 · Volume Check — Verify that sales data exists
n = spark.table(g("fact_sales")).count()
check("fact_sales_not_empty", "error", n > 0, f"{n:,} rows")

# 2 · Freshness Check — Compare the latest sales and source months
latest_sales = spark.table(g("fact_sales")).agg(F.max("order_date")).first()[0]
latest_file = sorted(f.name for f in dbutils.fs.ls(f"{LANDING}/orders") if f.name.startswith("orders_"))[-1][7:14]
check("fresh_data", "error", str(latest_sales)[:7] >= latest_file, f"latest sale {latest_sales}, latest file {latest_file}")

# 3 · Referential Integrity — Validate customer dimension keys
orphan_dim = spark.sql(f"SELECT count(*) FROM {g('fact_sales')} f LEFT ANTI JOIN {g('dim_customer')} c USING (customer_sk)").first()[0]
check("fact_dim_integrity", "error", orphan_dim == 0, f"{orphan_dim} lines without customer version")

# 4 · Flag unmatched refunds from one calendar month before the latest return, inclusive.
# The check name says 30d, but add_months uses calendar months.
orphans = spark.sql(f"""
  SELECT count(*) AS n, coalesce(round(sum(refund_amount)), 0) AS usd FROM {g('fact_returns')}
  WHERE is_orphan AND return_date >= add_months((SELECT max(return_date) FROM {g('fact_returns')}), -1)""").first()
check("no_orphan_refunds_last_30d", "error", orphans.n == 0, f"{orphans.n} refunds, ${orphans.usd:,.0f}")

# 5 · Anomaly Detection — Identify unusually high store refund rates
sc = spark.table(g("v_store_refund_scorecard"))
median = sc.agg(F.percentile_approx("refund_pct_of_revenue", 0.5)).first()[0]
outliers = [r.store_id for r in sc.filter(F.col("refund_pct_of_revenue") > 2 * median).collect()]
check("store_refund_outliers", "warning", not outliers, f"median {median}% → outliers {outliers}")

# 6 · Count corrected sales lines across all loaded months
fixed = spark.table(g("fact_sales")).filter("price_corrected").count()
check("pos_price_corrections", "warning", fixed == 0, f"{fixed} lines corrected for cents bug")

# COMMAND ----------

# Store data quality results in a Delta table
res_df = spark.createDataFrame(results, "run_ts TIMESTAMP, check_name STRING, severity STRING, passed BOOLEAN, detail STRING")
res_df.write.mode("append").saveAsTable(g("dq_results"))
display(spark.table(g("dq_results")).orderBy(F.desc("run_ts")).limit(20))

# COMMAND ----------

# Separate blocking errors from warnings
errors = [r[1] for r in results if r[2] == "error" and not r[3]]
warnings = [r[1] for r in results if r[2] == "warning" and not r[3]]

# Share quality metrics with downstream job tasks
dbutils.jobs.taskValues.set("dq_errors", len(errors))
dbutils.jobs.taskValues.set("dq_warnings", len(warnings))

# Fail the job task if any blocking check fails
if errors:
    raise Exception(f"❌ Data quality failed: {errors}  (warnings: {warnings})")
print(f"✅ All blocking checks passed. Warnings: {warnings or 'none'}")
