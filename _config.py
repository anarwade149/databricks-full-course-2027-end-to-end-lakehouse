# Databricks notebook source
# Shared names and paths for Python notebooks 00–03 and 08.
# Keep _config beside those notebooks so %run ./_config resolves.
# On Databricks Free Edition the default catalog is "workspace".
# For another catalog, also check SQL references in 04–06 and 09, landing_path in 07 and the bundle variable.

# COMMAND ----------

CATALOG = "workspace"

RAW_SCHEMA    = "retail_raw"       # holds the Volumes (files)
BRONZE        = "retail_bronze"    # raw, as-landed Delta tables
SILVER        = "retail_silver"    # cleaned, conformed, deduplicated
GOLD          = "retail_gold"      # star schema + business aggregates
PIPELINE      = "retail_pipeline"  # target schema for the Lakeflow declarative pipeline (notebook 07)

LANDING     = f"/Volumes/{CATALOG}/{RAW_SCHEMA}/landing"      # where "source systems" drop files
CHECKPOINTS = f"/Volumes/{CATALOG}/{RAW_SCHEMA}/checkpoints"  # Auto Loader state + inferred schemas

def t(schema, table):
    """Fully qualified 3-level name: catalog.schema.table"""
    return f"{CATALOG}.{schema}.{table}"

spark.sql(f"USE CATALOG {CATALOG}")
print(f"✅ catalog={CATALOG} | landing={LANDING}")
