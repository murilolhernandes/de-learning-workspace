# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Day 4 (SOLUTION): Bronze, silver and gold with Auto Loader
# MAGIC
# MAGIC Full solution. Only open this after asking for a hint, then a bigger hint.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 0: Setup (given, just run it)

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

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 1: The first files land (given)

# COMMAND ----------

arrive("transactions_2025_01.csv")
arrive("transactions_2025_02.csv")
display(dbutils.fs.ls(LANDING))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 2: Bronze with Auto Loader

# COMMAND ----------

def start_bronze():
    return (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("header", "true")
            .option("cloudFiles.schemaLocation", f"{CHECKPOINTS}/bronze")
            .load(LANDING)
            .select("*",
                    F.col("_metadata.file_path").alias("_source_file"),
                    F.current_timestamp().alias("_ingested_at"))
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
      "select('*', F.col('_metadata.file_path').alias('_source_file'), F.current_timestamp().alias('_ingested_at'))")

# COMMAND ----------

run_stream(start_bronze, "bronze (no new files)")
check("a re-run with no new files loads nothing: still 101,000", rows(BRONZE) == 101_000,
      "did the checkpointLocation change between runs?")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 3: Silver, an incremental MERGE from bronze

# COMMAND ----------

def to_silver(df):
    return (df
            .withColumn("fuel_gallons", F.col("fuel_gallons").cast("double"))
            .withColumn("item_count", F.col("item_count").cast("int"))
            .withColumn("total_amount", F.col("total_amount").cast("double"))
            .dropDuplicates(["transaction_id"])
            .withColumn("txn_time", F.try_to_timestamp(F.col("txn_ts")))
            .dropna(subset=["txn_time"])
            .withColumn("txn_date", F.col("txn_time").cast("date"))
            .drop("_rescued_data", "_ingested_at"))


def upsert_batch(batch_df, batch_id):
    session = batch_df.sparkSession
    clean = to_silver(batch_df)
    if not session.catalog.tableExists(SILVER):
        clean.write.saveAsTable(SILVER)
        return
    (DeltaTable.forName(session, SILVER).alias("t")
     .merge(clean.alias("s"), "t.transaction_id = s.transaction_id")
     .withSchemaEvolution()
     .whenMatchedUpdateAll()
     .whenNotMatchedInsertAll()
     .execute())


def start_silver():
    return (spark.readStream.table(BRONZE)
            .writeStream
            .foreachBatch(upsert_batch)
            .option("checkpointLocation", f"{CHECKPOINTS}/silver")
            .trigger(availableNow=True)
            .start())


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
# MAGIC ## Part 4: March lands, then the late file is sent twice (given)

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
# MAGIC ## Part 5: June brings a new column (given)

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
      "check the column name, and that to_silver does not drop it")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 6: Gold tables

# COMMAND ----------

spark.read.option("header", "true").schema(
    "store_id STRING, store_name STRING, state STRING, region STRING, brand STRING, opened_date DATE"
).csv(f"{RAW}/stores.csv").createOrReplaceTempView("stores_v")
spark.table(SILVER).createOrReplaceTempView("silver_v")

GOLD_STORE_SQL = f"""
CREATE OR REPLACE TABLE {GOLD_STORE} AS
SELECT s.txn_date,
       s.store_id,
       st.region,
       COUNT(*)                     AS txn_count,
       ROUND(SUM(s.total_amount), 2) AS revenue,
       ROUND(SUM(s.fuel_gallons), 2) AS fuel_gallons
FROM silver_v s
JOIN stores_v st ON s.store_id = st.store_id
GROUP BY s.txn_date, s.store_id, st.region
"""
spark.sql(GOLD_STORE_SQL)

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

weather = (spark.read.option("header", "true")
           .schema("region STRING, date DATE, temp_f DOUBLE, precip_in DOUBLE")
           .csv(f"{RAW}/weather_daily.csv"))

region_daily = (spark.table(GOLD_STORE)
                .groupBy("region", "txn_date")
                .agg(F.sum("txn_count").alias("txn_count"), F.round(F.sum("revenue"), 2).alias("revenue")))

gold_region = (region_daily
               .join(weather, (region_daily.region == weather.region) & (region_daily.txn_date == weather.date), "left")
               .select(region_daily.region, "txn_date", "txn_count", "revenue", "temp_f", "precip_in"))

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
# MAGIC ## Part 7: Lineage (given) and self-test: see the exercise notebook.
