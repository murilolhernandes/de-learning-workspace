# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Day 5 (SOLUTION): Data quality and governance
# MAGIC
# MAGIC **Goal:** rebuild Day 4's flow as a **managed pipeline** with quality rules, then protect and document a table.
# MAGIC By the end you can answer "how do you stop bad data reaching a report?" and "who can see customer data?"
# MAGIC
# MAGIC **Two files today**
# MAGIC - **This notebook:** setup, instructions, checks and the governance part.
# MAGIC - **`day05_pipeline/transformations/retail_quality.py`:** your pipeline code, TODOs 1-4. Databricks runs it as a pipeline.
# MAGIC
# MAGIC **How it works:** write one TODO, run the pipeline, come back here and run its check cell. Each check prints `PASS`
# MAGIC or `FAIL` with a hint. Stuck? Ask Claude for a hint first. The solutions are in `solutions/databricks/`.
# MAGIC
# MAGIC | Day 4: you did it by hand | Day 5: you declare it |
# MAGIC |---|---|
# MAGIC | Checkpoint and schema folders | The pipeline manages them |
# MAGIC | `run_stream`, restarts, running cells in order | The pipeline works out the order and retries |
# MAGIC | `dropna` quietly removed bad rows | **Expectations** count them, and a quarantine table keeps them |
# MAGIC
# MAGIC **Starting over:** run Part 0 again, then choose **Run pipeline with full table refresh** (in the menu next to the
# MAGIC run button). A normal run remembers the old files, so it would skip them.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 0: Setup (given, just run it)
# MAGIC
# MAGIC January and February land in a new folder, `landing/day05`. Your Day 4 tables are not touched.

# COMMAND ----------

from pyspark.sql import functions as F

CATALOG = "workspace"
SCHEMA = "retail"
RAW = f"/Volumes/{CATALOG}/{SCHEMA}/raw"
LANDING = f"/Volumes/{CATALOG}/{SCHEMA}/landing/day05"

BRONZE = f"{CATALOG}.{SCHEMA}.dq_bronze_txns"
SILVER = f"{CATALOG}.{SCHEMA}.dq_silver_txns"
QUARANTINE = f"{CATALOG}.{SCHEMA}.dq_quarantine_txns"
GOLD = f"{CATALOG}.{SCHEMA}.dq_gold_daily_store"
MEMBERS = f"{CATALOG}.{SCHEMA}.members_protected"
MASK_FN = f"{CATALOG}.{SCHEMA}.mask_loyalty_id"


def check(label, ok, hint=""):
    print(("PASS  " if ok else "FAIL  ") + label + ("" if ok else f"\n      hint: {hint}"))


def arrive(file_name, as_name=None):
    """Simulate a file landing: copy it from the raw volume into the landing folder."""
    dbutils.fs.cp(f"{RAW}/{file_name}", f"{LANDING}/{as_name or file_name}")
    print("arrived:", as_name or file_name)


def rows(table):
    return spark.table(table).count() if spark.catalog.tableExists(table) else None


spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.landing")
dbutils.fs.rm(LANDING, True)
dbutils.fs.mkdirs(LANDING)
arrive("transactions_2025_01.csv")
arrive("transactions_2025_02.csv")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 1: Bronze, and your first pipeline run
# MAGIC
# MAGIC A pipeline file **defines** tables. Each one is a function that returns a DataFrame, with a decorator on top:
# MAGIC
# MAGIC ```python
# MAGIC from pyspark import pipelines as dp
# MAGIC
# MAGIC @dp.table(name="my_stream_table")               # a streaming table: processes only new rows
# MAGIC def my_stream_table():
# MAGIC     return spark.readStream.table("some_source")
# MAGIC
# MAGIC @dp.materialized_view(name="my_summary")        # a batch result that the pipeline keeps up to date
# MAGIC def my_summary():
# MAGIC     return spark.read.table("my_stream_table").groupBy("x").count()
# MAGIC ```
# MAGIC
# MAGIC **TODO 1:** in `retail_quality.py`, define `dq_bronze_txns`. It is your Day 4 bronze without the write half.
# MAGIC
# MAGIC **Create the pipeline (once).** Button names may differ a little in your workspace:
# MAGIC 1. Click **+ New** > **ETL pipeline**.
# MAGIC 2. Next to the pipeline name, set the default catalog to `workspace` and the schema to `retail`.
# MAGIC 3. Open the menu beside **Use sample code**, choose **Add existing source code**, and pick the `day05_pipeline`
# MAGIC    folder as the root and its `transformations` folder as the source.
# MAGIC 4. Click **Dry run**, which checks the code without loading data. Then click **Run pipeline**.
# MAGIC
# MAGIC Free Edition allows one active pipeline at a time, which is all you need.

# COMMAND ----------

_b = spark.table(BRONZE) if spark.catalog.tableExists(BRONZE) else None
check("bronze has all 101,000 raw rows", rows(BRONZE) == 101_000,
      "did the pipeline run finish, with workspace.retail as the default catalog and schema?")
check("each row knows its file and load time",
      _b is not None and {"_source_file", "_ingested_at"} <= set(_b.columns),
      "the same select(...) as Day 4, between load() and the end of the function")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 2: Silver, with expectations
# MAGIC
# MAGIC An **expectation** is a named rule that every row is tested against. You choose what happens when a row breaks it:
# MAGIC
# MAGIC | Decorator | Bad row | Use it when |
# MAGIC |---|---|---|
# MAGIC | `@dp.expect(name, rule)` | Kept, and counted | You want to watch a number |
# MAGIC | `@dp.expect_or_drop(name, rule)` | Dropped, and counted | The row is unusable, but the rest are fine |
# MAGIC | `@dp.expect_or_fail(name, rule)` | The update stops | Carrying on would be worse than being late |
# MAGIC
# MAGIC `expect_all`, `expect_all_or_drop` and `expect_all_or_fail` take a dictionary of rules instead.
# MAGIC Expectation decorators go **between** `@dp.table(...)` and the function, and you can stack several.
# MAGIC
# MAGIC Read the given `DROP_RULES` and `typed_txns()` first. `known_store` is a **referential integrity** check: a rule can't
# MAGIC look in another table, so the helper joins `stores` first, and an unknown store ends up with a null `region`.
# MAGIC
# MAGIC **TODO 2:** define `dq_silver_txns`. A missing `loyalty_id` is normal (no card scanned), so that rule only warns.
# MAGIC Run the pipeline again.

# COMMAND ----------

_s = spark.table(SILVER) if spark.catalog.tableExists(SILVER) else None
check("silver has 99,534 clean rows, the same as Day 4", rows(SILVER) == 99_534,
      "return typed_txns() and drop the rows that break DROP_RULES")
check("rows without a loyalty_id are still there",
      _s is not None and _s.filter("loyalty_id IS NULL").count() > 0,
      "has_loyalty_id should warn, not drop")

# COMMAND ----------

# MAGIC %md
# MAGIC **See the metrics:** open the pipeline, find the **Tables** tab at the bottom, and click **View data quality** in the
# MAGIC `dq_silver_txns` row. How many rows broke `valid_time`? What share have no loyalty id?
# MAGIC
# MAGIC Compare that with Day 4, where `dropna` removed the same rows and nobody would have known.
# MAGIC
# MAGIC ## Part 3: Quarantine, so dropped rows are not lost
# MAGIC
# MAGIC Expectations count dropped rows but don't keep them. Somebody will ask *which* rows were dropped, so real teams
# MAGIC often send them to a **quarantine** table.
# MAGIC
# MAGIC **TODO 3:** define `dq_quarantine_txns`. The helper `failed_rules()` gives you a text column that is **empty** when
# MAGIC the row is good. Run the pipeline again.

# COMMAND ----------

_q = spark.table(QUARANTINE) if spark.catalog.tableExists(QUARANTINE) else None
check("quarantine has 466 rows", rows(QUARANTINE) == 466,
      "add failed_rules() as a column, then keep only the rows where it is not empty")
check("they all broke valid_time, and only that",
      _q is not None and "failed_rules" in _q.columns
      and [r[0] for r in _q.select("failed_rules").distinct().collect()] == ["valid_time"],
      "name the column failed_rules")
check("no row disappeared: silver + quarantine = 100,000 unique transactions",
      (rows(SILVER) or 0) + (rows(QUARANTINE) or 0) == 100_000,
      "quarantine must be the exact opposite of silver")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 4: Gold, with a rule that stops the pipeline
# MAGIC
# MAGIC **TODO 4:** define `dq_gold_daily_store` with `@dp.materialized_view` and the `has_sales` fail rule. This is Day 4's
# MAGIC `GOLD_STORE` grouping without the stores join, because silver already has `region`. Run the pipeline again.

# COMMAND ----------

_g = spark.table(GOLD) if spark.catalog.tableExists(GOLD) else None
check("gold has 2,950 rows: 50 stores x 59 days", rows(GOLD) == 2_950, "one row per txn_date, store_id, region")
check("gold has the right columns",
      _g is not None and {"txn_date", "store_id", "region", "txn_count", "revenue"} <= set(_g.columns),
      "alias the count and the rounded sum")
check("gold revenue matches silver revenue",
      _g is not None and "revenue" in _g.columns
      and abs(_g.agg(F.sum("revenue")).first()[0] - spark.table(SILVER).agg(F.sum("total_amount")).first()[0]) < 1,
      "sum total_amount from dq_silver_txns")

# COMMAND ----------

# MAGIC %md
# MAGIC Comparing a total between two layers is called **reconciliation**. It is a simple check that catches a lot of bugs.
# MAGIC
# MAGIC ## Part 5: A bad delivery and a repeat delivery (given, just run it)
# MAGIC
# MAGIC A broken cash register sends 9 rows: 3 good ones, 1 exact duplicate and 5 bad ones. February is also sent again
# MAGIC under a new name. **Before you look:** what should happen to bronze, silver and quarantine?
# MAGIC
# MAGIC Run this cell, **run the pipeline**, then run the check cell.

# COMMAND ----------

BAD_ROWS = """transaction_id,store_id,txn_ts,loyalty_id,fuel_gallons,item_count,total_amount
T90000001,S001,2025-02-10 08:00:00,,0.0,1,-20.00
T90000002,S999,2025-02-10 08:05:00,,0.0,2,11.50
T90000003,S002,not-a-date,,5.0,0,15.25
T90000004,S003,2025-02-10 08:10:00,,0.0,1,
T90000005,S999,2025-02-10 08:15:00,,0.0,1,-5.00
T90000006,S001,2025-02-10 08:20:00,L000001,10.0,0,30.50
T90000007,S002,2025-02-10 08:25:00,,0.0,3,18.75
T90000008,S003,2025-02-10 08:30:00,L000002,8.0,1,27.40
T90000006,S001,2025-02-10 08:20:00,L000001,10.0,0,30.50
"""
dbutils.fs.put(f"{LANDING}/transactions_broken_register.csv", BAD_ROWS, True)
arrive("transactions_2025_02.csv", "transactions_2025_02_resent.csv")
print("Now run the pipeline (a normal run, not a full refresh), then run the next cell.")

# COMMAND ----------

check("bronze grew to 151,509: it keeps everything", rows(BRONZE) == 151_509,
      "run the pipeline after the files arrive")
check("silver grew by only the 3 good rows, to 99,537", rows(SILVER) == 99_537,
      "are all three DROP_RULES applied to silver?")
check("quarantine grew by the 5 bad rows, to 471", rows(QUARANTINE) == 471,
      "run the pipeline after the files arrive")
if spark.catalog.tableExists(QUARANTINE):
    display(spark.table(QUARANTINE).filter("transaction_id LIKE 'T9%'")
            .select("transaction_id", "store_id", "txn_ts", "total_amount", "failed_rules", "_source_file")
            .orderBy("transaction_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC Look at `T90000005`: it broke two rules, and `_source_file` tells you which delivery to ask about.
# MAGIC
# MAGIC **A tradeoff to know:** here `dropDuplicates` keeps the **first** version of each transaction and remembers every id,
# MAGIC so its memory keeps growing. Day 4's MERGE also accepted **corrections** to existing rows. In a pipeline, the
# MAGIC equivalent of that MERGE is called **AUTO CDC**. You only need to recognize the name for now.
# MAGIC
# MAGIC The same metrics are also in the pipeline's **event log**, so a team can build alerts on them (given, just run it).

# COMMAND ----------

try:
    display(spark.sql(f"""
        SELECT e.name AS rule, SUM(e.passed_records) AS passed, SUM(e.failed_records) AS failed
        FROM (
            SELECT explode(from_json(
                details:flow_progress.data_quality.expectations,
                'array<struct<name: string, dataset: string, passed_records: bigint, failed_records: bigint>>'
            )) AS e
            FROM event_log(TABLE({SILVER}))
            WHERE event_type = 'flow_progress'
        )
        GROUP BY e.name
    """))
except Exception as e:
    print("The event log query did not run here; use View data quality instead.\n", str(e)[:300])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 6: Governance, deciding who sees what
# MAGIC
# MAGIC Unity Catalog stores permissions and documentation **with the table**, so the same rules apply in notebooks,
# MAGIC dashboards and jobs. You will use four tools:
# MAGIC
# MAGIC | Tool | What it answers | SQL shape |
# MAGIC |---|---|---|
# MAGIC | Comment | What is this table? | `COMMENT ON TABLE t IS '...'` |
# MAGIC | Tag | Is this column sensitive? | `ALTER TABLE t ALTER COLUMN c SET TAGS ('key' = 'value')` |
# MAGIC | Grant | Who can read it? | `GRANT SELECT ON TABLE t TO some_group` |
# MAGIC | Column mask | Who sees the real value? | `ALTER TABLE t ALTER COLUMN c SET MASK my_function` |
# MAGIC
# MAGIC This setup cell makes a small table to protect (given, just run it).

# COMMAND ----------

spark.sql(f"DROP TABLE IF EXISTS {MEMBERS}")
spark.sql(f"DROP FUNCTION IF EXISTS {MASK_FN}")
(spark.read.option("header", "true").schema("loyalty_id STRING, join_date DATE, segment STRING")
 .csv(f"{RAW}/loyalty_members.csv").write.saveAsTable(MEMBERS))
display(spark.table(MEMBERS).limit(3))

# COMMAND ----------

# MAGIC %md
# MAGIC **TODO 5:** fill in the five statements.
# MAGIC 1. Add a comment to the table: one sentence on what it holds.
# MAGIC 2. Tag the `loyalty_id` column with `'pii' = 'true'`. (PII is personally identifiable information.)
# MAGIC 3. Grant `SELECT` on the table to `` `account users` `` (everyone in your account, which is only you). Keep the backticks.
# MAGIC 4. Create the function `MASK_FN`. It takes `loyalty_id STRING` and returns the real value if
# MAGIC    `is_account_group_member('loyalty_admins')`, otherwise `'***'` followed by the last 3 characters.
# MAGIC    The shape is `CREATE OR REPLACE FUNCTION name(arg TYPE) RETURN CASE WHEN ... THEN ... ELSE ... END`.
# MAGIC 5. Set it as the mask on `loyalty_id`.
# MAGIC
# MAGIC You are not in a `loyalty_admins` group, so if the mask works, even you (the owner) will see masked values.
# MAGIC To run this cell again, run the setup cell above first.

# COMMAND ----------

COMMENT_SQL = f"COMMENT ON TABLE {MEMBERS} IS 'One row per loyalty member, with join date and segment'"
TAG_SQL = f"ALTER TABLE {MEMBERS} ALTER COLUMN loyalty_id SET TAGS ('pii' = 'true')"
GRANT_SQL = f"GRANT SELECT ON TABLE {MEMBERS} TO `account users`"
MASK_FN_SQL = f"""
    CREATE OR REPLACE FUNCTION {MASK_FN}(loyalty_id STRING)
    RETURN CASE WHEN is_account_group_member('loyalty_admins') THEN loyalty_id
                ELSE concat('***', right(loyalty_id, 3)) END
"""
SET_MASK_SQL = f"ALTER TABLE {MEMBERS} ALTER COLUMN loyalty_id SET MASK {MASK_FN}"

for name, stmt in [("comment", COMMENT_SQL), ("tag", TAG_SQL), ("grant", GRANT_SQL),
                   ("mask function", MASK_FN_SQL), ("set mask", SET_MASK_SQL)]:
    if stmt is None:
        print(f"TODO: {name}")
        continue
    try:
        spark.sql(stmt)
        print(f"ran: {name}")
    except Exception as e:
        print(f"{name} failed. {type(e).__name__}: {str(e)[:300]}")

# COMMAND ----------

_desc = {r["col_name"]: r["data_type"] for r in spark.sql(f"DESCRIBE TABLE EXTENDED {MEMBERS}").collect()}
check("the table has a comment", bool(_desc.get("Comment")), "COMMENT ON TABLE ... IS '...'")
_tags = spark.sql(f"""SELECT tag_value FROM {CATALOG}.information_schema.column_tags
    WHERE schema_name = '{SCHEMA}' AND table_name = 'members_protected'
      AND column_name = 'loyalty_id' AND tag_name = 'pii'""").collect()
check("loyalty_id is tagged as pii", [r[0] for r in _tags] == ["true"], "SET TAGS ('pii' = 'true') on the column")
_grants = spark.sql(f"SHOW GRANTS ON TABLE {MEMBERS}").collect()
check("account users can read the table",
      any(r[0] == "account users" and r[1] == "SELECT" for r in _grants),
      "GRANT SELECT ON TABLE ... TO `account users`")
_ids = [r[0] for r in spark.table(MEMBERS).select("loyalty_id").limit(100).collect()]
check("loyalty_id is masked, like ***001", all(i.startswith("***") and len(i) == 6 for i in _ids),
      "concat('***', right(loyalty_id, 3)) in the ELSE branch, then SET MASK")

# COMMAND ----------

# MAGIC %md
# MAGIC **Good to know**
# MAGIC - A grant on a table isn't enough alone: the reader also needs `USE CATALOG` and `USE SCHEMA` on its parents.
# MAGIC - Grant to **groups**, not to people, and give only what they need. This is called **least privilege**.
# MAGIC - A tag doesn't hide anything. It labels the column so people and policies can find it. The **mask** hides it.
# MAGIC - `dq_silver_txns` still shows real loyalty ids. In a real project, you would protect them there too.
# MAGIC
# MAGIC **Coming on Day 6:** Lakeflow Jobs will run this pipeline on a schedule, with retries, and feed one dashboard.
# MAGIC
# MAGIC ## Self-test (answer out loud, as in an interview)
# MAGIC 1. How do you stop bad data from reaching a report? Explain warn, drop and fail, with an example of when to use each.
# MAGIC 2. Why keep a quarantine table if the pipeline already counts the dropped rows?
# MAGIC 3. A table has customer ids. How do you let analysts use it without seeing them, and what is the difference between
# MAGIC    a grant, a tag and a mask?
