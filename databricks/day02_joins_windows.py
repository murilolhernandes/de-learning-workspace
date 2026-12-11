# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Day 2: Schemas, joins and windows, in Python and SQL
# MAGIC
# MAGIC **Goal:** combine the retail tables the way a real pipeline does: read many files at once, join transactions
# MAGIC to stores, loyalty members and basket items, then use window functions for rankings and running totals.
# MAGIC
# MAGIC **How this notebook works** (same as Day 1)
# MAGIC - Run cells top to bottom with **Shift+Enter**, on **Serverless** compute.
# MAGIC - Cells marked `` are yours. Replace each `None` with working code.
# MAGIC - Each part ends with a **check cell** that prints `PASS` or `FAIL` with a hint.
# MAGIC - Stuck? Ask Claude for a hint, then a bigger hint. The solution is in `solutions/databricks/`, so don't open it yet.
# MAGIC
# MAGIC **Before you start:** Day 1 must be done, because this notebook uses the files you uploaded to the `raw` volume.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 0: Setup (given, just run it)

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import Window

CATALOG = "workspace"
SCHEMA = "retail"
RAW = f"/Volumes/{CATALOG}/{SCHEMA}/raw"


def check(label, ok, hint=""):
    print(("PASS  " if ok else "FAIL  ") + label + ("" if ok else f"\n      hint: {hint}"))


print("Files in the volume:", len(dbutils.fs.ls(RAW)))  # should be 16

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 1: Read many files at once, and know where each row came from
# MAGIC
# MAGIC In a real data lake, data arrives as many files: one per month, plus late files. Spark reads them all in one go
# MAGIC with a **glob** pattern such as `transactions_2025_*.csv`.
# MAGIC
# MAGIC A schema can also be written as a **DDL string**, which is shorter than a `StructType` and reads like SQL:
# MAGIC `"transaction_id STRING, total_amount DOUBLE, ..."`.
# MAGIC
# MAGIC Every file-based DataFrame has a hidden `_metadata` column. `_metadata.file_name` tells you which file a row
# MAGIC came from, which matters for debugging and auditing ("which file brought in these bad rows?").
# MAGIC
# MAGIC **:**
# MAGIC 1. `TXN_DDL`: the 7-column transactions schema from Day 1 as a DDL string.
# MAGIC 2. `all_txns`: read **every** `transactions_2025_*.csv` file with that schema, plus a column `source_file`
# MAGIC    holding `_metadata.file_name`.
# MAGIC 3. `rows_per_file`: one row per `source_file` with a `count` column, ordered by `source_file`.

# COMMAND ----------

TXN_DDL = "transaction_id STRING, store_id STRING, txn_ts STRING, loyalty_id STRING, fuel_gallons DOUBLE, item_count INT, total_amount DOUBLE"

all_txns = spark.read.format("csv").option("header", "true").schema(TXN_DDL).load(f"{RAW}/transactions_2025_0*.csv").withColumn("source_file", F.col("_metadata.file_name"))

rows_per_file = all_txns.groupBy(F.col("source_file")).count().orderBy(F.col("source_file"))

# COMMAND ----------

display(rows_per_file)

# COMMAND ----------

check("schema string has 7 columns", TXN_DDL is not None and len(TXN_DDL.split(",")) == 7,
      "'name TYPE, name TYPE, ...' with STRING, DOUBLE and INT")
check("all_txns has 303,000 rows", all_txns is not None and all_txns.count() == 303_000,
      "use a * in the file name, and option('header', True)")
check("rows_per_file has 7 files including the late one",
      rows_per_file is not None and rows_per_file.count() == 7
      and "transactions_2025_03_late.csv" in [r["source_file"] for r in rows_per_file.collect()],
      "F.col('_metadata.file_name'), then groupBy('source_file').count()")

# COMMAND ----------

# MAGIC %md
# MAGIC **Think about it (no code):** `transactions_2025_06.csv` has an extra 8th column, `payment_method`. Look at
# MAGIC `all_txns.columns`. Where did it go, and why did Spark not complain? You will fix this on Day 3 with
# MAGIC schema evolution.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 2: Clean January, then read the other tables
# MAGIC
# MAGIC From here on we work with January only, so results come back fast.
# MAGIC
# MAGIC **:** build `txns` from `all_txns` in one chain:
# MAGIC 1. keep only rows whose `source_file` is `transactions_2025_01.csv`,
# MAGIC 2. drop duplicate `transaction_id`s,
# MAGIC 3. add `txn_time` by parsing `txn_ts` safely (remember ANSI mode from Day 1),
# MAGIC 4. drop rows where `txn_time` is null,
# MAGIC 5. add `txn_date`, the date part of `txn_time`.
# MAGIC
# MAGIC Then read `transaction_items_2025_01.jsonl` into `items` with the schema `ITEMS_DDL` (given). The other two
# MAGIC tables are small and given.

# COMMAND ----------

txns = all_txns.filter(F.col("source_file") == "transactions_2025_01.csv").dropDuplicates(["transaction_id"]).withColumn("txn_time", F.try_to_timestamp(F.col("txn_ts"))).dropna(subset=["txn_time"]).withColumn("txn_date", F.to_date(F.col("txn_time")))

ITEMS_DDL = "transaction_id STRING, sku STRING, category STRING, quantity INT, price DOUBLE"
items =  spark.read.format("json").option("header", "true").schema(ITEMS_DDL).load(f"{RAW}/transaction_items_2025_01.jsonl")

stores = spark.read.option("header", True).csv(f"{RAW}/stores.csv")
members = spark.read.option("header", True).csv(f"{RAW}/loyalty_members.csv")

# COMMAND ----------

check("txns has 49,758 clean rows", txns is not None and txns.count() == 49_758,
      "filter file, dropDuplicates, try_to_timestamp, isNotNull: in that order")
check("txns has a txn_date column of type date", txns is not None and dict(txns.dtypes).get("txn_date") == "date",
      "F.to_date('txn_time')")
check("items has 95,662 rows", items is not None and items.count() == 95_662,
      "spark.read.schema(ITEMS_DDL).json(path): JSON Lines needs no extra options")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 3: Joins
# MAGIC
# MAGIC | Join type | Keeps | Retail question it answers |
# MAGIC |---|---|---|
# MAGIC | `inner` | rows with a match on both sides | "add the store's region to each sale" |
# MAGIC | `left` | every left row, nulls when no match | "add the member segment, but keep non-members" |
# MAGIC | `left_anti` | left rows with **no** match | "which sales had no store items?" |
# MAGIC
# MAGIC **Broadcast join:** `stores` has 50 rows. `F.broadcast(stores)` sends a copy to every worker, so the big table
# MAGIC is not shuffled across the network. Spark often does this on its own for small tables, and the hint makes it explicit.
# MAGIC
# MAGIC **:**
# MAGIC 1. `txn_store`: inner join `txns` to a **broadcast** `stores` on `store_id`.
# MAGIC 2. `txn_segment`: left join `txns` to `members` on `loyalty_id`, then replace a null `segment` with
# MAGIC    `"non_member"` (look up `F.coalesce`).
# MAGIC 3. `fuel_only`: transactions in `txns` with no rows in `items` (an anti join).
# MAGIC 4. `inactive_members`: rows of `members` with no transaction in January.

# COMMAND ----------

txn_store = txns.join(F.broadcast(stores), on="store_id", how="inner")

txn_segment = txns.join(F.broadcast(members), on="loyalty_id", how="left").withColumn("segment", F.coalesce(F.col("segment"), F.lit("non_member")))       

fuel_only = txns.join(F.broadcast(items), on="transaction_id", how="left_anti")  

inactive_members = members.join(txns, on="loyalty_id", how="left_anti")

# COMMAND ----------

if txn_store is not None:
    txn_store.explain()  # look for BroadcastHashJoin (or PhotonBroadcastHashJoin) in the plan

# COMMAND ----------

import contextlib
import io

def _plan(df):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.explain()
    return buf.getvalue()

check("txn_store keeps all 49,758 rows and has region",
      txn_store is not None and txn_store.count() == 49_758 and "region" in txn_store.columns,
      "txns.join(..., 'store_id'): every store_id exists in stores")
check("txn_store uses a broadcast join", txn_store is not None and "Broadcast" in _plan(txn_store),
      "wrap the small side: F.broadcast(stores)")
_seg = {r["segment"]: r["count"] for r in txn_segment.groupBy("segment").count().collect()} if txn_segment is not None else {}
check("29,900 non_member rows", _seg.get("non_member") == 29_900 and sum(_seg.values()) == 49_758,
      "a 'left' join keeps non-members; F.coalesce returns its first non-null argument")
check("fuel_only = 7,055", fuel_only is not None and fuel_only.count() == 7_055,
      "an anti join keeps left rows that have no match: which table belongs on the left?")
check("inactive_members = 7,478", inactive_members is not None and inactive_members.count() == 7_478,
      "start from members this time")

# COMMAND ----------

# MAGIC %md
# MAGIC **Sanity check you can quote in an interview:** count the rows of `txns` where `item_count == 0`. It should match
# MAGIC `fuel_only`. Two independent ways to get the same number is how you build trust in a pipeline.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 4: Window functions
# MAGIC
# MAGIC `groupBy` collapses rows. A **window** keeps every row and adds a value computed over a group of related rows.
# MAGIC
# MAGIC ```python
# MAGIC w = Window.partitionBy("store_id").orderBy("txn_date")   # per store, in date order
# MAGIC F.lag("revenue").over(w)                                 # value from the previous row
# MAGIC F.sum("revenue").over(w.rowsBetween(Window.unboundedPreceding, Window.currentRow))  # running total
# MAGIC F.row_number().over(Window.partitionBy("region").orderBy(F.desc("revenue")))       # 1, 2, 3...
# MAGIC ```
# MAGIC
# MAGIC **:**
# MAGIC 1. `store_daily`: one row per `store_id` and `txn_date` with `revenue` = sum of `total_amount`, rounded to 2.
# MAGIC 2. `store_running`: `store_daily` plus `running_revenue` (running total per store by date, rounded to 2)
# MAGIC    and `prev_day_revenue` (the store's revenue on its previous day).
# MAGIC 3. `top3_per_region`: from `txn_store`, revenue per `region` and `store_id` (rounded to 2), a `rank` column
# MAGIC    using `row_number` within each region by revenue (highest first), keeping ranks 1 to 3.

# COMMAND ----------

store_daily = txns.groupBy("store_id", "txn_date").agg(
    F.round(F.sum(F.col("total_amount")), 2).alias("revenue"))#.show()

w_store = Window.partitionBy("store_id").orderBy("txn_date")
store_running = store_daily.withColumn(
    "running_revenue", F.round(F.sum(F.col("revenue")).over(w_store.rowsBetween(Window.unboundedPreceding, Window.currentRow)), 2)
).withColumn(
    "prev_day_revenue", F.lag(F.col("revenue")).over(w_store)
)#.show()

w_region = Window.partitionBy("region").orderBy(F.desc("revenue"))
top3_per_region = txn_store.groupBy("region", "store_id").agg(
    F.round(F.sum(F.col("total_amount")), 2).alias("revenue")
).withColumn(
    "rank", F.row_number().over(w_region)
).filter(F.col("rank") <= 3)#.show()

# COMMAND ----------

display(store_running.filter("store_id = 'S030'").orderBy("txn_date"))

# COMMAND ----------

check("store_daily = 1,550 rows (50 stores x 31 days)", store_daily is not None and store_daily.count() == 1_550,
      "groupBy('store_id', 'txn_date')")
_rows = (store_running.filter("store_id = 'S030'").orderBy("txn_date").collect()
         if store_running is not None else [])
check("S030 running total: 1,073.85 then 2,515.38, ending at 44,799.01",
      len(_rows) == 31 and abs(_rows[0]["running_revenue"] - 1073.85) < 0.01
      and abs(_rows[1]["running_revenue"] - 2515.38) < 0.01 and abs(_rows[-1]["running_revenue"] - 44799.01) < 0.01,
      "sum over Window.partitionBy('store_id').orderBy('txn_date') with rowsBetween(unboundedPreceding, currentRow)")
check("S030 prev_day_revenue: null on Jan 1, 1,073.85 on Jan 2",
      len(_rows) == 31 and _rows[0]["prev_day_revenue"] is None and abs(_rows[1]["prev_day_revenue"] - 1073.85) < 0.01,
      "F.lag('revenue').over(same window, without rowsBetween)")
_top = ({(r["region"], r["rank"]): r["store_id"] for r in top3_per_region.collect()}
        if top3_per_region is not None else {})
check("top3_per_region: 9 rows, #1 stores are S042 (East), S010 (South), S030 (West)",
      len(_top) == 9 and _top.get(("East", 1)) == "S042" and _top.get(("South", 1)) == "S010"
      and _top.get(("West", 1)) == "S030",
      "groupBy('region', 'store_id'), row_number over partitionBy('region').orderBy(F.desc('revenue')), filter rank <= 3")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 5: The same windows in SQL
# MAGIC
# MAGIC Many interviews ask for "top N per group" in SQL. Write it here against the temp view `txn_store_v`.
# MAGIC
# MAGIC **:** `top3_sql` must return `region`, `store_id`, `revenue` (rounded to 2) and `rank`, ranks 1 to 3 only.
# MAGIC A window result cannot go straight into `WHERE`, so compute it in a CTE (`WITH ... AS (...)`) or a subquery first.
# MAGIC
# MAGIC **Databricks bonus:** Databricks SQL also has `QUALIFY`, which filters on a window result without a CTE.
# MAGIC Try it in the `%sql` cell once your CTE version passes.

# COMMAND ----------

if txn_store is not None:
    txn_store.createOrReplaceTempView("txn_store_v")

top3_sql = """
WITH store_revenue AS (
    SELECT region, store_id, ROUND(SUM(total_amount), 2) AS revenue 
    FROM txn_store_v
    GROUP BY region, store_id
),
store_window AS (
    SELECT region, store_id, revenue, ROW_NUMBER() OVER (PARTITION BY region ORDER BY revenue DESC) AS rank
    FROM store_revenue
)
SELECT * FROM store_window WHERE rank <= 3
"""

print(txn_store.columns)
print(spark.table("txn_store_v").columns)
# -- : WITH store_revenue AS (...), then rank, then keep rank <= 3

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Paste your query here and run it. Then try a version with QUALIFY instead of the CTE.
# MAGIC -- WITH store_revenue AS (
# MAGIC --     SELECT region, store_id, ROUND(SUM(total_amount), 2) AS revenue 
# MAGIC --     FROM txn_store_v
# MAGIC --     GROUP BY region, store_id
# MAGIC -- ),
# MAGIC -- store_window AS (
# MAGIC --     SELECT region, store_id, revenue, ROW_NUMBER() OVER (PARTITION BY region ORDER BY revenue DESC) AS rank
# MAGIC --     FROM store_revenue
# MAGIC -- )
# MAGIC -- SELECT * FROM store_window WHERE rank <= 3
# MAGIC SELECT region, store_id, ROUND(SUM(total_amount), 2) AS revenue, RANK() OVER (PARTITION BY region ORDER BY ROUND(SUM(total_amount), 2) DESC) AS rank
# MAGIC     FROM txn_store_v
# MAGIC     GROUP BY region, store_id
# MAGIC     QUALIFY rank <= 3

# COMMAND ----------

try:
    _sql = {(r["region"], r["rank"]): r["store_id"] for r in spark.sql(top3_sql).collect()}
    check("SQL matches Python", _sql == _top and len(_sql) == 9,
          "PARTITION BY region ORDER BY revenue DESC, then WHERE rank <= 3 outside the CTE")
except Exception as e:
    check("SQL runs", False, f"{type(e).__name__}: {str(e)[:150]}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 6: Save the joined data as a silver table
# MAGIC
# MAGIC `txn_store` is cleaned (no duplicates, no bad timestamps) and enriched (store region and brand). That is what a
# MAGIC **silver** table is. Day 3 builds on it.
# MAGIC
# MAGIC **:** save `txn_store` as the managed table `SILVER_TABLE`, overwriting it if it exists.

# COMMAND ----------

SILVER_TABLE = f"{CATALOG}.{SCHEMA}.silver_transactions_jan"

txn_store.write.mode("overwrite").saveAsTable(SILVER_TABLE)

spark.sql(f"DESCRIBE HISTORY {SILVER_TABLE}").display()

# : write txn_store to SILVER_TABLE

# COMMAND ----------

try:
    _t = spark.table(SILVER_TABLE)
    check("silver table has 49,758 rows with region and txn_date",
          _t.count() == 49_758 and {"region", "txn_date"} <= set(_t.columns), "txn_store.write.mode('overwrite')...")
except Exception as e:
    check("table exists", False, f"{type(e).__name__}: {str(e)[:150]}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Self-test (answer out loud, as in an interview)
# MAGIC 1. When would you use a broadcast join, and what problem does it avoid?
# MAGIC 2. What is the difference between `row_number`, `rank` and `dense_rank` when two stores tie on revenue?
# MAGIC 3. The June file had an extra column. What happened to it in Part 1, and why could that be dangerous in production?