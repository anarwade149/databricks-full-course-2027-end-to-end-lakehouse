# Databricks Full Course 2027 | Build an End-to-End Lakehouse

### Project: *The MegaMart Refund Mystery*

A hands-on Databricks project on **Databricks Free Edition**. One retail dataset, raw files to AI/BI dashboard, and a real case to solve along the way.

## Get started
1. Sign up at Databricks Free Edition and open your workspace.
2. **Workspace → your user folder → ⋮ → Import → File** → choose the zip of this repo (or import each notebook).
3. Open `00_setup_and_generate_data`, attach **Serverless**, mode = `initial`, **Run all**.

Everything uses the default catalog `workspace`. Using another catalog? Change it in `_config` and in the first line of notebooks 04, 05, 06, 09.

## Notebooks
| # | Notebook | Topic | ~min |
|---|---|---|---|
| 00 | setup_and_generate_data | UC schemas, Volumes, messy source data (+ incremental batches) | 8 |
| 01 | spark_essentials | DataFrames, lazy eval, plans, joins, Python ↔ SQL | 12 |
| 02 | bronze_ingestion | read_files, COPY INTO, Auto Loader, rescued data, schema evolution | 12 |
| 03 | silver_transformations | cleaning, dedupe, quarantine, POS-bug fix, MERGE, SCD2, constraints | 15 |
| 04 | delta_lake_deep_dive | history, time travel, RESTORE, CDF, liquid clustering, VACUUM, clones | 12 |
| 05 | gold_and_analytics | star schema, point-in-time joins, window functions — **solve the case** | 14 |
| 06 | unity_catalog_governance | grants, tags, column masks, row filters, lineage | 6 |
| 07 | lakeflow_pipeline | declarative pipeline, expectations, AUTO CDC (run as a pipeline) | 10 |
| 08 | jobs_and_dq_checks | multi-task job, retries, alerts, DQ checks that fail the run | 7 |
| 09 | dashboard_and_genie | AI/BI dashboard datasets, Genie space, AI functions | 6 |

`databricks.yml` defines the same job and pipeline as code (Declarative Automation Bundle, formerly Databricks Asset Bundles).

## Generator modes
`initial` (all of 2025) → `incremental_1` (Jan 2026, new `promo_code` column) → `incremental_2` (Feb 2026) · `reset` drops everything.

## Free Edition notes
- Serverless only: no `sparkContext`, RDDs or `.cache()` — none are used here.
- Daily compute quota: the full run uses a small fraction of it.
- AI functions in notebook 09 are optional; skip if your tier doesn't offer them.

