# Databricks Sprint (7 days, then apply)

## Goal
Murphy USA's data team works only in Databricks. Redo the basics on the real platform, starting with
Apache Spark, so you can say "I built this in Databricks" when you apply. Everything runs in your own free
**Databricks Free Edition** account. Never paste your login or tokens into this repo or a chat.

## Concepts
- Workspace, notebooks, serverless compute
- Unity Catalog: `catalog.schema.table`, volumes for files, lineage, permissions
- Same Spark and Delta as local, with differences: `spark` and `display()` are provided, ANSI mode is on, no RDDs
- Auto Loader, Lakeflow pipelines with expectations, Lakeflow Jobs, a simple dashboard

## Plan
| Day | Notebook | Topic |
|---|---|---|
| 1 | `day01_spark_tutorial.py` | Workspace tour, upload data, Spark basics, first Delta table |
| 2 | `day02_joins_windows.py` | Schemas, joins, windows, Python and SQL side by side |
| 3 | `day03_delta_uc.py` | Delta in Unity Catalog: MERGE, time travel, rollback, schema evolution |
| 4 | `day04_medallion_autoloader.py` | Bronze/silver/gold with Auto Loader, streaming MERGE, lineage |
| 5 | `day05_quality_governance.py` + `day05_pipeline/` | Managed pipeline with expectations, quarantine, grants, tags, masks |
| 5+ | `simulator_daily_sales.py` | After Day 5: create new days of sales with planted problems, and check they are caught |
| 6 | coming next | Lakeflow Jobs: tasks, retries, schedules, one dashboard |
| 7 | coming next | Mock interview, then apply |

Each day is built after you finish the one before it.

## Steps (one-time setup)
1. Make sure `data/raw/` has files. If not, run `make data`.
2. Get the notebook into Databricks, using either option:
   - **Git folder (recommended):** Workspace > **Create** > **Git folder**, then paste this repo's GitHub URL.
     Pull to get new days, and commit your work back from Databricks. A private repo needs a GitHub
     token that you set up inside Databricks yourself.
   - **Import:** Workspace > your user folder > **Import** > choose `day01_spark_tutorial.py`.
3. Open the notebook, pick **Serverless** compute and follow Part 0 to upload `data/raw/` to the volume.
   The data is git-ignored, so it never comes through the Git folder.

## How to check your work
Every part ends with a check cell that prints `PASS` or `FAIL` with a hint. A day is done when every
check passes. Tell Claude and it ticks the day in `PROGRESS.md`. Solutions are in `solutions/databricks/`:
ask for a hint first.

## Self-test questions
1. What is Unity Catalog, and why does a company want it instead of plain files in cloud storage?
2. What is the difference between a managed table and a file in a volume?
3. How does your local Docker Spark project map to what you are doing in Databricks?
