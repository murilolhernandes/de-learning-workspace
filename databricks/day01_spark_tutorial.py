# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Day 1: Apache Spark tutorial, inside Databricks
# MAGIC
# MAGIC **Goal:** run the Spark basics you already know on the real platform Murphy USA uses.
# MAGIC
# MAGIC **How this notebook works**
# MAGIC - Run cells top to bottom with **Shift+Enter**.
# MAGIC - Cells marked `TODO` are yours. Replace each `None` with working code.
# MAGIC - After each part a **check cell** prints `PASS` or `FAIL` with a hint. Keep going until every check passes.
# MAGIC - Stuck? Ask Claude for a hint, then a bigger hint. The solution is in `solutions/databricks/`, so don't open it yet.
# MAGIC
# MAGIC **Compute:** at the top right, pick **Serverless**. The Free Edition only has serverless compute, which starts in seconds and needs no cluster setup.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 0: Where data lives in Databricks (given, just run it)
# MAGIC
# MAGIC Databricks organizes everything with **Unity Catalog** in three levels: `catalog.schema.table`.
# MAGIC - **Catalog** is the top-level container. Free Edition gives you one called `workspace`.
# MAGIC - **Schema** (also called a database) groups related tables. We make one called `retail`.
# MAGIC - **Volume** is a governed folder for *files* (CSV, JSON). Tables are for *data you query*.
# MAGIC
# MAGIC The cell below creates the schema and a volume called `raw` for your files.

# COMMAND ----------

CATALOG = "workspace"
SCHEMA = "retail"
RAW = f"/Volumes/{CATALOG}/{SCHEMA}/raw"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.raw")
print("Ready:", RAW)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Upload the data (one time)
# MAGIC 1. On your computer, the files are in the workspace's `data/raw/` folder. (If it is empty, run `make data` first.)
# MAGIC 2. In Databricks, click **Catalog** in the left sidebar, then `workspace` > `retail` > **Volumes** > `raw`.
# MAGIC 3. Click **Upload to this volume** and drag in **all** the files from `data/raw/`.
# MAGIC 4. Run the next cell. You should see 16 files.

# COMMAND ----------

display(dbutils.fs.ls(RAW))

# COMMAND ----------

# Check helper (given). It prints instead of crashing, so you can see every result.
def check(label, ok, hint=""):
    print(("PASS  " if ok else "FAIL  ") + label + ("" if ok else f"\n      hint: {hint}"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 1: The `spark` object is already there
# MAGIC
# MAGIC Locally you built a `SparkSession` yourself in `spark_session.py`. In Databricks, `spark` already exists in every notebook,
# MAGIC and Delta Lake is already the default table format. There are no jars and no config to manage.
# MAGIC
# MAGIC On serverless compute, your notebook talks to Spark through **Spark Connect**, a client/server protocol.
# MAGIC That is why some low-level things, like `spark.sparkContext` and the RDD API, are not available here. Use DataFrames.

# COMMAND ----------

print("Spark version:", spark.version)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 2: Read a CSV with an explicit schema
# MAGIC
# MAGIC Columns: `transaction_id, store_id, txn_ts, loyalty_id, fuel_gallons, item_count, total_amount`.
# MAGIC
# MAGIC **TODO:** build the schema (ids and `txn_ts` as strings, `fuel_gallons` and `total_amount` as doubles,
# MAGIC `item_count` as an integer, all nullable). Then read `transactions_2025_01.csv` (it has a header row) into `jan`.
# MAGIC You did this in Week 1. Try it from memory before you look back.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType

transactions_schema = StructType([
    StructField("transaction_id", StringType()),
    StructField("store_id", StringType()),
    StructField("txn_ts", StringType()),
    StructField("loyalty_id", StringType()),
    StructField("fuel_gallons", DoubleType()),
    StructField("item_count", IntegerType()),
    StructField("total_amount", DoubleType())
])

jan = spark.read.format("csv").option("header", "true").option("inferSchema", "true").schema(transactions_schema).load(f"{RAW}/transactions_2025_01.csv")

# COMMAND ----------

display(jan)  # Try the chart and filter buttons above the results; display() is Databricks-only.

# COMMAND ----------

check("schema has 7 columns", transactions_schema is not None and len(transactions_schema.fields) == 7,
      "one StructField per column")
check("jan has 50,500 rows", jan is not None and jan.count() == 50_500, "header=True and schema=...")
check("total_amount is a double", jan is not None and dict(jan.dtypes).get("total_amount") == "double",
      "DoubleType() for money columns")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 3: Transformations vs actions
# MAGIC
# MAGIC Run the next cell. `explain()` prints the plan Spark *would* run, but nothing has run yet.
# MAGIC Spark is lazy: transformations build a plan, and actions execute it.
# MAGIC
# MAGIC **TODO:** label each operation as `"transformation"` or `"action"`.

# COMMAND ----------

plan_only = jan.filter(F.col("total_amount") > 100).select("store_id", "total_amount")
plan_only.explain()

# COMMAND ----------

TRANSFORMATIONS_VS_ACTIONS = {
    "select": "transformation",               
    "filter": "transformation",               
    "withColumn": "transformation",           
    "groupBy + agg": "transformation",        
    "count": "action",                
    "display": "action",
    "write / saveAsTable": "action",  
}

# COMMAND ----------

_expected = {"select": "transformation", "filter": "transformation", "withColumn": "transformation",
             "groupBy + agg": "transformation", "count": "action", "display": "action",
             "write / saveAsTable": "action"}
_wrong = [k for k, v in _expected.items() if TRANSFORMATIONS_VS_ACTIONS.get(k) != v]
check("all labels correct", not _wrong, f"rethink: {_wrong}. Does it return a new DataFrame, or a result?")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 4: filter, withColumn, and the messy rows
# MAGIC
# MAGIC The data has deliberate problems: duplicate transactions, missing loyalty ids and bad timestamps.
# MAGIC
# MAGIC **TODO:**
# MAGIC 1. `large`: rows where `total_amount` is at least 50.
# MAGIC 2. `no_loyalty`: rows where `loyalty_id` is null.
# MAGIC 3. `with_ts`: add a column `txn_time` that parses `txn_ts` with the format `yyyy-MM-dd HH:mm:ss`.
# MAGIC 4. `bad_ts`: rows of `with_ts` where `txn_time` is null (the timestamp could not be parsed).
# MAGIC 5. `deduped`: `jan` with duplicate `transaction_id`s removed.
# MAGIC
# MAGIC **Databricks gotcha for step 3:** serverless runs with **ANSI mode on**. Plain `to_timestamp` throws an
# MAGIC error on a bad value like `not-a-date` instead of returning null. Look for the `try_` version of the function.
# MAGIC (Locally ANSI was off, so you never saw this. It makes a good interview story.)

# COMMAND ----------

large = jan.filter(F.col("total_amount") >= 50)       
no_loyalty = jan.filter(F.col("loyalty_id").isNull())
with_ts = jan.withColumn("txn_time", F.try_to_timestamp(F.col("txn_ts"), F.lit("yyyy-MM-dd HH:mm:ss")))
bad_ts = with_ts.filter(F.col("txn_time").isNull())
deduped = jan.dropDuplicates(["transaction_id"])

# COMMAND ----------

check("large baskets = 17,487", large is not None and large.count() == 17_487, ">= 50, not > 50")
check("missing loyalty = 30,326", no_loyalty is not None and no_loyalty.count() == 30_326, ".isNull()")
check("bad timestamps = 245", bad_ts is not None and bad_ts.count() == 245,
      "F.try_to_timestamp(col, F.lit(format)), then filter for null")
check("deduped = 50,000", deduped is not None and deduped.count() == 50_000, "dropDuplicates([...])")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 5: groupBy and agg
# MAGIC
# MAGIC **TODO:** `sales_by_store` with one row per `store_id`, a `txn_count` column (number of rows) and a `revenue`
# MAGIC column (sum of `total_amount`, rounded to 2 decimals), ordered by revenue, highest first.

# COMMAND ----------

sales_by_store = jan.groupBy("store_id").agg(
    F.count("*").alias("txn_count"),
    F.round(F.sum(F.col("total_amount")), 2).alias("revenue")
).orderBy(F.desc("revenue"))

# COMMAND ----------

_top = sales_by_store.first() if sales_by_store is not None else None
check("50 stores", sales_by_store is not None and sales_by_store.count() == 50, "groupBy('store_id')")
check("top store is S030 with 1,052 txns and 45,721.40",
      _top is not None and _top["store_id"] == "S030" and _top["txn_count"] == 1052
      and abs(_top["revenue"] - 45721.40) < 0.01,
      "F.count('*'), F.round(F.sum(...), 2), then orderBy(F.col('revenue').desc())")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 6: The same thing in SQL
# MAGIC
# MAGIC Python and SQL run on the same engine and produce the same plan. Analysts at Murphy USA will mostly write SQL,
# MAGIC and engineers switch between both.
# MAGIC
# MAGIC **TODO:** write the Part 5 query in SQL against the temp view `jan_transactions`.
# MAGIC Then try the `%sql` cell below it. In a notebook you can switch any cell's language.

# COMMAND ----------

jan.createOrReplaceTempView("jan_transactions")

sales_by_store_sql = """
SELECT store_id, COUNT(*) AS txn_count, ROUND(SUM(total_amount), 2) AS revenue 
FROM jan_transactions 
GROUP BY store_id 
ORDER BY revenue DESC;
"""

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Paste your query here and run it. The results grid has a + button to add a chart.
# MAGIC SELECT store_id, COUNT(*) AS txn_count, ROUND(SUM(total_amount), 2) AS revenue 
# MAGIC FROM jan_transactions 
# MAGIC GROUP BY store_id 
# MAGIC ORDER BY revenue DESC;

# COMMAND ----------

try:
    _sql_top = spark.sql(sales_by_store_sql).first()
    check("SQL matches Python", _sql_top["store_id"] == "S030" and abs(_sql_top["revenue"] - 45721.40) < 0.01,
          "GROUP BY store_id ... ORDER BY revenue DESC")
except Exception as e:
    check("SQL runs", False, f"{type(e).__name__}: {str(e)[:150]}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 7: Save it as a Delta table (your first bronze table)
# MAGIC
# MAGIC Locally you wrote Delta to a *path*. In Databricks you usually save a **managed table** with a three-level name,
# MAGIC and Unity Catalog tracks where the files live, who can read them and where the data came from (lineage).
# MAGIC
# MAGIC **TODO:** write `jan` to the table `BRONZE_TABLE`, overwriting it if it already exists. Then look at its history.

# COMMAND ----------

BRONZE_TABLE = f"{CATALOG}.{SCHEMA}.bronze_transactions_jan"

jan.write.mode("overwrite").saveAsTable(BRONZE_TABLE)

spark.sql(f"DESCRIBE HISTORY {BRONZE_TABLE}").display()

# COMMAND ----------

try:
    check("bronze table has 50,500 rows", spark.table(BRONZE_TABLE).count() == 50_500, "mode('overwrite')")
    _fmt = spark.sql(f"DESCRIBE DETAIL {BRONZE_TABLE}").first()["format"]
    check("it is a Delta table", _fmt == "delta", "Delta is the default, so no .format() is needed")
except Exception as e:
    check("table exists", False, f"{type(e).__name__}: {str(e)[:150]}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Explore (5 minutes, no code)
# MAGIC Open **Catalog** > `workspace` > `retail` > `bronze_transactions_jan` and look at these tabs:
# MAGIC **Overview** (schema), **Sample data**, **Details** (where the files live), **History** and **Lineage**.
# MAGIC
# MAGIC ## Self-test (answer out loud, as in an interview)
# MAGIC 1. What is the difference between a catalog, a schema, a table and a volume in Unity Catalog?
# MAGIC 2. Name two things that are different running Spark in Databricks serverless compared with your local Docker Spark.
# MAGIC 3. Why did `to_timestamp` behave differently here, and how did you handle the bad rows?