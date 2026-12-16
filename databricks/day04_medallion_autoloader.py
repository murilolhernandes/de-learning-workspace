# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Day 4: Bronze, silver and gold with Auto Loader
# MAGIC
# MAGIC **Goal:** build the medallion pipeline the way Databricks teams do. Files land in a folder over several "days".
# MAGIC **Auto Loader** picks up only the new ones into **bronze**, a streaming **MERGE** keeps **silver** clean and
# MAGIC deduplicated, and two **gold** tables answer business questions, one of them a sales + weather table for
# MAGIC demand forecasting.
# MAGIC
# MAGIC | Layer | What it holds | Rule |
# MAGIC |---|---|---|
# MAGIC | Bronze | Every raw row, as strings, plus where and when it came from | Append only, never clean, never lose a row |
# MAGIC | Silver | Typed, deduplicated, valid rows, one per `transaction_id` | Idempotent: re-running changes nothing |
# MAGIC | Gold | Aggregates shaped for one use (a report, a model) | Rebuilt from silver, never from bronze |
# MAGIC
# MAGIC **How this notebook works** (same as Days 1-3)
# MAGIC - Run cells top to bottom with **Shift+Enter**, on **Serverless** compute.
# MAGIC - Cells marked `TODO` are yours. Replace each `None` (or the TODO comment) with working code.
# MAGIC - Each part ends with a **check cell** that prints `PASS` or `FAIL` with a hint.
# MAGIC - Stuck? Ask Claude for a hint, then a bigger hint. The solution is in `solutions/databricks/`, so don't open it yet.
# MAGIC
# MAGIC **Important:** files arrive step by step and the checks expect that order. If something goes wrong, fix your code
# MAGIC and **re-run from Part 0**, which deletes the tables, the landing folder and the checkpoints.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 0: Setup (given, just run it)
# MAGIC
# MAGIC Two new volumes:
# MAGIC - `landing` is where upstream systems drop files. We fill it ourselves with `arrive(...)`, which copies a file
# MAGIC   from `raw` to simulate a delivery.
# MAGIC - `checkpoints` is where each stream remembers what it has already processed.
# MAGIC
# MAGIC `run_stream(...)` starts a stream, waits until it has caught up, and restarts it once if a file brought a new
# MAGIC column (you will see why in Part 5).

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql import functions as F

CATALOG = "workspace"
SCHEMA = "retail"
RAW = f"/Volumes/{CATALOG}/{SCHEMA}/raw"
LANDING = f"/Volumes/{CATALOG}/{SCHEMA}/landing/transactions"
CHECKPOINTS = f"/Volumes/{CATALOG}/{SCHEMA}/checkpoints"

BRONZE = f"{CATALOG}.{SCHEMA}.bronze_transactions"
SILVER = f"{CATALOG}.{SCHEMA}.silver_txns"
GOLD_STORE = f"{CATALOG}.{SCHEMA}.gold_daily_store_sales"
GOLD_REGION = f"{CATALOG}.{SCHEMA}.gold_region_daily_weather"
SOURCE_COLS = ["transaction_id", "store_id", "txn_ts", "loyalty_id", "fuel_gallons", "item_count", "total_amount"]


def check(label, ok, hint=""):
    print(("PASS  " if ok else "FAIL  ") + label + ("" if ok else f"\n      hint: {hint}"))


def arrive(file_name, as_name=None):
    """Simulate a file landing: copy it from the raw volume into the landing folder."""
    dbutils.fs.cp(f"{RAW}/{file_name}", f"{LANDING}/{as_name or file_name}")
    print("arrived:", as_name or file_name)


def run_stream(start_fn, label, attempts=3):
    """Start a stream, wait until it has processed every available file, and restart it after a schema change."""
    for attempt in range(1, attempts + 1):
        query = start_fn()
        if query is None:
            print(f"TODO: {start_fn.__name__}() still returns None")
            return
        try:
            query.awaitTermination()
            print(f"{label}: up to date")
            return
        except Exception as e:
            msg = str(e)
            if attempt == attempts or not ("UNKNOWN_FIELD" in msg or "schema" in msg.lower()):
                raise
            print(f"{label}: attempt {attempt} stopped on a schema change (expected once):\n  {msg[:300]}\n"
                  "  The new schema is saved, so a restart picks it up. In a job, a retry does this for you.")


def rows(table):
    return spark.table(table).count() if spark.catalog.tableExists(table) else None


for t in (BRONZE, SILVER, GOLD_STORE, GOLD_REGION):
    spark.sql(f"DROP TABLE IF EXISTS {t}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.landing")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.checkpoints")
dbutils.fs.rm(LANDING, True)
dbutils.fs.rm(CHECKPOINTS, True)
dbutils.fs.mkdirs(LANDING)
print("Starting clean. Files in raw:", len(dbutils.fs.ls(RAW)), "| files in landing:", len(dbutils.fs.ls(LANDING)))
# should print 16 and 0

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 1: The first files land (given, just run it)
# MAGIC
# MAGIC In a real company, a point-of-sale system drops a file into cloud storage every night. Here, January and
# MAGIC February arrive first.

# COMMAND ----------

arrive("transactions_2025_01.csv")
arrive("transactions_2025_02.csv")
display(dbutils.fs.ls(LANDING))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 2: Bronze with Auto Loader
# MAGIC
# MAGIC On Days 1-3 you read a folder with `spark.read`, which reads **every** file each time. With years of files that
# MAGIC gets slow, and you must remember which files you already loaded. **Auto Loader** (`format("cloudFiles")`) is a
# MAGIC stream that does this for you:
# MAGIC
# MAGIC ```python
# MAGIC (spark.readStream.format("cloudFiles")
# MAGIC     .option("cloudFiles.format", "csv")                 # the file type it should look for
# MAGIC     .option("header", "true")                           # normal CSV reader options still work
# MAGIC     .option("cloudFiles.schemaLocation", some_path)     # where it stores the schema it inferred
# MAGIC     .load(folder)
# MAGIC  .writeStream
# MAGIC     .option("checkpointLocation", some_path)            # where it remembers which files are done
# MAGIC     .option("mergeSchema", "true")                      # let the bronze table accept new columns
# MAGIC     .trigger(availableNow=True)                         # process what is there now, then stop
# MAGIC     .toTable(table_name))
# MAGIC ```
# MAGIC
# MAGIC Things to know:
# MAGIC - **Checkpoint:** the stream's memory. A re-run with no new files does nothing. That is **exactly-once** loading.
# MAGIC - **`availableNow`:** "streaming" does not mean always on. The stream runs like a batch job, then stops. A
# MAGIC   scheduled job (Day 6) runs it every night. Serverless compute only allows this kind of trigger.
# MAGIC - **No schema given:** Auto Loader infers one and, for CSV, keeps every column as a **string**. That is what you
# MAGIC   want in bronze: nothing can fail to parse, so no row is ever lost. It also adds `_rescued_data`, which catches
# MAGIC   values that don't fit the schema.
# MAGIC - **`_metadata.file_path`:** a hidden column that tells you which file each row came from.
# MAGIC
# MAGIC **TODO:** write `start_bronze()` so that it **returns** the stream (the `.toTable(...)` result):
# MAGIC 1. Read `LANDING` with Auto Loader, as CSV with a header. Use `f"{CHECKPOINTS}/bronze"` as the schema location.
# MAGIC 2. Keep every column and add `_source_file` (from `_metadata.file_path`) and `_ingested_at` (`F.current_timestamp()`).
# MAGIC 3. Write it to `BRONZE` with checkpoint `f"{CHECKPOINTS}/bronze"`, `mergeSchema` on and an `availableNow` trigger.

# COMMAND ----------

def start_bronze():
    return (
        spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("header", "true")
            .option("cloudFiles.schemaLocation", f"{CHECKPOINTS}/bronze")
            .load(LANDING)
            .select("*", F.col('_metadata.file_path').alias('_source_file'), F.current_timestamp().alias('_ingested_at'))
        .writeStream
            .option("checkpointLocation", f"{CHECKPOINTS}/bronze")
            .option("mergeSchema", "true")
            .trigger(availableNow=True)
            .toTable(BRONZE))

run_stream(start_bronze, "bronze")

# COMMAND ----------

_b = spark.table(BRONZE) if spark.catalog.tableExists(BRONZE) else None
check("bronze has all 101,000 raw rows (duplicates and bad timestamps included)", rows(BRONZE) == 101_000,
      "bronze keeps everything: no cleaning, no dropDuplicates")
check("the source columns are all strings, plus _rescued_data",
      _b is not None and all(dict(_b.dtypes).get(c) == "string" for c in SOURCE_COLS)
      and "_rescued_data" in _b.columns,
      "don't set a schema or cloudFiles.inferColumnTypes: CSV columns then stay strings")
check("each row knows its file and when it was loaded",
      _b is not None and {"_source_file", "_ingested_at"} <= set(_b.columns)
      and _b.select("_source_file").distinct().count() == 2,
      "select('*', F.col('_metadata.file_path').alias('_source_file'), ...) between load() and writeStream")

# COMMAND ----------

# MAGIC %md
# MAGIC The nightly job runs again, but no new file has landed. Run this cell (given).

# COMMAND ----------

run_stream(start_bronze, "bronze (no new files)")
check("a re-run with no new files loads nothing: still 101,000", rows(BRONZE) == 101_000,
      "did the checkpointLocation change between runs?")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 3: Silver, an incremental MERGE from bronze
# MAGIC
# MAGIC Silver reads bronze **as a stream too** (`spark.readStream.table(BRONZE)`), so each run sees only the rows bronze
# MAGIC added since last time. But a stream can only *append*, and silver needs an upsert (Day 3). The bridge is
# MAGIC **`foreachBatch`**: Spark hands your function each micro-batch as a normal DataFrame, and you can do anything
# MAGIC with it, including a MERGE.
# MAGIC
# MAGIC ```python
# MAGIC def upsert_batch(batch_df, batch_id):          # Spark calls this once per micro-batch
# MAGIC     session = batch_df.sparkSession            # inside foreachBatch, use this session, not the global `spark`
# MAGIC     ...
# MAGIC
# MAGIC spark.readStream.table(BRONZE).writeStream.foreachBatch(upsert_batch).option(...).trigger(...).start()
# MAGIC ```
# MAGIC
# MAGIC In June a new column arrives. A Day 3 MERGE would reject it, so add **`.withSchemaEvolution()`** right after
# MAGIC `.merge(...)`. (SQL version: `MERGE WITH SCHEMA EVOLUTION INTO ...`.)
# MAGIC
# MAGIC **TODO:**
# MAGIC 1. `to_silver(df)`: cast `fuel_gallons` and `total_amount` to `double` and `item_count` to `int`, then do Day 3's
# MAGIC    `clean_txns` steps (drop duplicate ids, parse `txn_time` safely, drop null `txn_time`, add `txn_date`), then
# MAGIC    drop `_rescued_data` and `_ingested_at`. Keep `_source_file`: it is lineage.
# MAGIC 2. `upsert_batch`: after the given first-run branch, MERGE `clean` into `SILVER` on `transaction_id` with schema
# MAGIC    evolution, updating matches and inserting new keys.
# MAGIC 3. `start_silver()`: return a stream that reads `BRONZE`, uses `foreachBatch(upsert_batch)`, checkpoint
# MAGIC    `f"{CHECKPOINTS}/silver"`, and an `availableNow` trigger, ending with `.start()`.

# COMMAND ----------

def to_silver(df):
    return (
        df.withColumns({
            "fuel_gallons": F.col("fuel_gallons").cast("double"),
            "total_amount": F.col("total_amount").cast("double"),
            "item_count": F.col("item_count").cast("int")
        })
        .dropDuplicates(["transaction_id"])
        .withColumn("txn_time", F.try_to_timestamp(F.col("txn_ts")))
        .dropna(subset="txn_time")
        .withColumn("txn_date", F.col("txn_time").cast("date"))
        .drop("_rescued_data", "_ingested_at")
    )


def upsert_batch(batch_df, batch_id):
    session = batch_df.sparkSession
    clean = to_silver(batch_df)
    if not session.catalog.tableExists(SILVER):  # given: the very first batch creates the table
        clean.write.saveAsTable(SILVER)
        return
    ( 
        DeltaTable.forName(session, SILVER).alias("t")
            .merge(clean.alias("s"), "t.transaction_id = s.transaction_id")
            .withSchemaEvolution()
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
    )


def start_silver():
    return (
        spark.readStream.table(BRONZE)
        .writeStream.foreachBatch(upsert_batch)
        .option("checkpointLocation", f"{CHECKPOINTS}/silver")
        .trigger(availableNow=True)
        .start()
    )
    

run_stream(start_silver, "silver")

# COMMAND ----------

_s = spark.table(SILVER) if spark.catalog.tableExists(SILVER) else None
check("silver has 99,534 clean rows", rows(SILVER) == 99_534,
      "101,000 minus 1,000 duplicates minus the bad timestamps")
check("transaction_id is unique in silver",
      _s is not None and _s.select("transaction_id").distinct().count() == _s.count(),
      "dropDuplicates(['transaction_id']) inside to_silver, and MERGE on transaction_id")
check("typed columns: double totals, timestamp txn_time, date txn_date",
      _s is not None and dict(_s.dtypes).get("total_amount") == "double"
      and dict(_s.dtypes).get("txn_time") == "timestamp" and dict(_s.dtypes).get("txn_date") == "date",
      "cast fuel_gallons/total_amount to double and item_count to int")
check("bronze housekeeping columns are not in silver",
      _s is not None and "_rescued_data" not in _s.columns and "_ingested_at" not in _s.columns,
      ".drop('_rescued_data', '_ingested_at')")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 4: March lands, then the late file is sent twice (given, just run it)
# MAGIC
# MAGIC Notice that you write **no new code**: the same two streams handle every delivery. That is the point of an
# MAGIC incremental pipeline. Then upstream re-sends the late file under a new name. Watch what each layer does.

# COMMAND ----------

arrive("transactions_2025_03.csv")
arrive("transactions_2025_03_late.csv")
run_stream(start_bronze, "bronze")
run_stream(start_silver, "silver")
check("bronze 151,500 and silver 149,299", (rows(BRONZE), rows(SILVER)) == (151_500, 149_299),
      "re-run from Part 0 if a step ran twice")

arrive("transactions_2025_03_late.csv", as_name="transactions_2025_03_late_RESENT.csv")
run_stream(start_bronze, "bronze")
run_stream(start_silver, "silver")
check("bronze grew to 153,003 (it keeps the resent file)", rows(BRONZE) == 153_003, "bronze is append-only history")
check("silver stayed at 149,299 (MERGE matched every resent row)", rows(SILVER) == 149_299,
      "if silver grew, upsert_batch appended instead of merging")

# COMMAND ----------

# MAGIC %md
# MAGIC **Think about it (no code):** why is it *good* that bronze holds the resent file twice? (Answer: bronze is the
# MAGIC record of what you received. If silver logic has a bug, you fix it and rebuild silver from bronze, without
# MAGIC asking upstream to send anything again. `_source_file` even tells you which delivery each row came from.)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 5: June brings a new column (given, just run it)
# MAGIC
# MAGIC June's file has `payment_method`. By default Auto Loader **stops** the stream when it sees a new column, after
# MAGIC saving the new schema in the schema location. On restart it carries on with the new column. (That mode is called
# MAGIC `addNewColumns`. Others: `rescue` puts unknown columns in `_rescued_data`, `none` ignores them.) `run_stream`
# MAGIC restarts it for you, so expect one "stopped on a schema change" message.

# COMMAND ----------

for f in ("transactions_2025_04.csv", "transactions_2025_05.csv", "transactions_2025_06.csv"):
    arrive(f)
run_stream(start_bronze, "bronze")
run_stream(start_silver, "silver")

# COMMAND ----------

_s = spark.table(SILVER)
check("bronze has 304,503 rows and silver 298,575", (rows(BRONZE), rows(SILVER)) == (304_503, 298_575),
      "if bronze is short, the restart after the schema change did not run")
check("payment_method reached bronze and silver",
      "payment_method" in spark.table(BRONZE).columns and "payment_method" in _s.columns,
      "bronze: .option('mergeSchema', 'true') on writeStream. silver: .withSchemaEvolution() on the merge")
check("payment_method is filled for June and null before June",
      _s.filter("month(txn_date) = 6 AND payment_method IS NULL").count() == 0
      and _s.filter("month(txn_date) < 6 AND payment_method IS NOT NULL").count() == 0,
      "check that to_silver does not drop the column")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 6: Gold tables, one in SQL and one in Python
# MAGIC
# MAGIC Gold answers a question. Two questions here:
# MAGIC 1. **Store managers:** how did each store do each day? (`GOLD_STORE`, in SQL)
# MAGIC 2. **Demand forecasting:** how do sales in a region move with the weather? (`GOLD_REGION`, in Python). This is
# MAGIC    the start of the feature table from your capstone plan.
# MAGIC
# MAGIC Gold here is small, so we rebuild it fully from silver each run (`CREATE OR REPLACE TABLE ... AS SELECT`, or
# MAGIC `mode("overwrite")`). That is a normal, simple choice; incremental gold is an optimization for huge tables.
# MAGIC
# MAGIC **TODO 1:** write `GOLD_STORE_SQL`, a `CREATE OR REPLACE TABLE {GOLD_STORE} AS SELECT ...` that joins `silver_v`
# MAGIC to `stores_v` on `store_id` and returns one row per `txn_date`, `store_id`, `region` with:
# MAGIC `txn_count` (number of transactions), `revenue` (sum of `total_amount`, rounded to 2) and `fuel_gallons`
# MAGIC (sum, rounded to 2).

# COMMAND ----------

spark.read.option("header", "true").schema(
    "store_id STRING, store_name STRING, state STRING, region STRING, brand STRING, opened_date DATE"
).csv(f"{RAW}/stores.csv").createOrReplaceTempView("stores_v")
spark.table(SILVER).createOrReplaceTempView("silver_v")

GOLD_STORE_SQL = f"""
    CREATE OR REPLACE TABLE {GOLD_STORE} AS 
    SELECT s.txn_date, s.store_id, st.region, COUNT(*) AS txn_count, ROUND(SUM(total_amount), 2) AS revenue, ROUND(SUM(fuel_gallons), 2) AS fuel_gallons
    FROM silver_v as s
    LEFT JOIN stores_v as st
        ON s.store_id = st.store_id
    GROUP BY s.txn_date, s.store_id, st.region
"""

try:
    spark.sql(GOLD_STORE_SQL)
except Exception as e:
    print(f"{type(e).__name__}: {str(e)[:300]}")

# COMMAND ----------

_g = spark.table(GOLD_STORE) if spark.catalog.tableExists(GOLD_STORE) else None
check("9,050 rows: 50 stores x 181 days", rows(GOLD_STORE) == 9_050, "GROUP BY s.txn_date, s.store_id, st.region")
_r = _g.filter("store_id = 'S001' AND txn_date = '2025-03-15'").first() if _g is not None else None
check("S001 on 2025-03-15: 35 transactions, $1,564.61",
      _r is not None and _r["txn_count"] == 35 and abs(_r["revenue"] - 1564.61) < 0.01,
      "COUNT(*) AS txn_count, ROUND(SUM(s.total_amount), 2) AS revenue")
check("total revenue is about $12,634,740.74",
      _g is not None and abs(_g.agg(F.sum("revenue")).first()[0] - 12_634_740.74) < 1,
      "revenue must come from silver, not bronze (bronze has duplicates)")

# COMMAND ----------

# MAGIC %md
# MAGIC **TODO 2:** build `GOLD_REGION` in Python.
# MAGIC 1. `region_daily`: from `GOLD_STORE`, group by `region` and `txn_date`; sum `txn_count` and sum `revenue`
# MAGIC    (round to 2), keeping those names. (Gold can build on gold.)
# MAGIC 2. `gold_region`: **left** join `weather` on region **and** `txn_date = date`, and keep `region`, `txn_date`,
# MAGIC    `txn_count`, `revenue`, `temp_f`, `precip_in`. Watch out: both sides have a `region` column, so pick one.
# MAGIC 3. Write `gold_region` to `GOLD_REGION`, overwriting.

# COMMAND ----------

weather = (spark.read.option("header", "true")
           .schema("region STRING, date DATE, temp_f DOUBLE, precip_in DOUBLE")
           .csv(f"{RAW}/weather_daily.csv"))

region_daily = (
    spark.table(GOLD_STORE).groupBy("region", "txn_date").agg(
        F.sum(F.col("txn_count")).alias("txn_count"),
        F.round(F.sum(F.col("revenue")), 2).alias("revenue")
    )
)


gold_region = region_daily.alias("r").join(weather.alias("w"), (F.col("w.region") == F.col("r.region")) & (F.col("r.txn_date") == F.col("w.date")), "left").select(F.col("r.region"), F.col("r.txn_date"), F.col("r.txn_count"), F.col("r.revenue"), F.col("w.temp_f"), F.col("w.precip_in"))

gold_region.write.mode("overwrite").saveAsTable(GOLD_REGION)

# COMMAND ----------

_w = spark.table(GOLD_REGION) if spark.catalog.tableExists(GOLD_REGION) else None
check("543 rows: 3 regions x 181 days", rows(GOLD_REGION) == 543,
      "group by region and txn_date before the join")
check("every row has weather", _w is not None and _w.filter("temp_f IS NULL").count() == 0,
      "join on region AND date (txn_date = date)")
_r = _w.filter("region = 'South' AND txn_date = '2025-03-15'").first() if _w is not None else None
check("South on 2025-03-15: 437 transactions, about $19,371.86, 63.2 F",
      _r is not None and _r["txn_count"] == 437 and abs(_r["revenue"] - 19371.86) < 0.1 and _r["temp_f"] == 63.2,
      "sum txn_count and revenue from GOLD_STORE, then left join weather")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 7: See the lineage (given, no code)
# MAGIC
# MAGIC Unity Catalog recorded every read and write you just did.
# MAGIC 1. Click **Catalog** in the left sidebar, then `workspace` > `retail` > `gold_region_daily_weather`.
# MAGIC 2. Open the **Lineage** tab and click **See lineage graph**.
# MAGIC 3. Follow it back: gold region <- gold store <- silver <- bronze. In an interview, this answers
# MAGIC    "a number in a report looks wrong; how do you find where it came from?"
# MAGIC
# MAGIC Then run the cell below and read silver's history: one row per micro-batch MERGE.

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {SILVER}").select("version", "timestamp", "operation", "operationMetrics"))

# COMMAND ----------

# MAGIC %md
# MAGIC **Coming on Day 5:** Lakeflow Declarative Pipelines let you write this same bronze/silver/gold flow as a few
# MAGIC table definitions, and Databricks manages the checkpoints, retries and data quality rules for you. Having built it
# MAGIC by hand first, you will know what it is doing underneath.
# MAGIC
# MAGIC ## Self-test (answer out loud, as in an interview)
# MAGIC 1. Walk me through your bronze, silver and gold layers. What rule does each layer follow, and why does bronze
# MAGIC    keep duplicates and bad rows?
# MAGIC 2. What does Auto Loader give you over `spark.read` on a folder? What is the checkpoint for, and what happens when
# MAGIC    a file arrives with a new column?
# MAGIC 3. A stream can only append. How did you keep silver deduplicated, and what happens if the same file is
# MAGIC    delivered twice?
