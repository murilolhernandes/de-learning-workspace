# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Day 3: Delta tables in Unity Catalog: MERGE, time travel, schema evolution
# MAGIC
# MAGIC **Goal:** run a Delta table the way a real pipeline does. Load March, upsert a late file with `MERGE`, apply
# MAGIC (and then undo) a corrections file, look back in time, and let the table accept June's new column.
# MAGIC
# MAGIC **How this notebook works** (same as Days 1 and 2)
# MAGIC - Run cells top to bottom with **Shift+Enter**, on **Serverless** compute.
# MAGIC - Cells marked `TODO` are yours. Replace each `None` (or the TODO comment) with working code.
# MAGIC - Each part ends with a **check cell** that prints `PASS` or `FAIL` with a hint.
# MAGIC - Stuck? Ask Claude for a hint, then a bigger hint. The solution is in `solutions/databricks/`, so don't open it yet.
# MAGIC
# MAGIC **Important:** this notebook changes one table step by step, and the checks expect that order. If something goes
# MAGIC wrong, fix your code and **re-run from Part 0**, which drops the table and starts clean.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 0: Setup (given, just run it)

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql import functions as F

CATALOG = "workspace"
SCHEMA = "retail"
RAW = f"/Volumes/{CATALOG}/{SCHEMA}/raw"
TABLE = f"{CATALOG}.{SCHEMA}.silver_transactions"

TXN_DDL = ("transaction_id STRING, store_id STRING, txn_ts STRING, loyalty_id STRING, "
           "fuel_gallons DOUBLE, item_count INT, total_amount DOUBLE")


def check(label, ok, hint=""):
    print(("PASS  " if ok else "FAIL  ") + label + ("" if ok else f"\n      hint: {hint}"))


def current_version():
    """The newest version number in the table's Delta log, or None if the table doesn't exist yet."""
    if not spark.catalog.tableExists(TABLE):
        return None
    return spark.sql(f"DESCRIBE HISTORY {TABLE} LIMIT 1").first()["version"]


spark.sql(f"DROP TABLE IF EXISTS {TABLE}")
print("Starting clean. Files in the volume:", len(dbutils.fs.ls(RAW)))  # should be 16

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 1: A reusable cleaning function, and the first version of the table
# MAGIC
# MAGIC On Day 2 you cleaned January in one chain. A pipeline cleans **every** file the same way, so the chain belongs
# MAGIC in a function: one place to fix, one place to test.
# MAGIC
# MAGIC Every write to a Delta table adds a numbered **version** to its transaction log (`_delta_log`). Version 0 is
# MAGIC the table's creation. That log is what makes MERGE, time travel and rollback possible.
# MAGIC
# MAGIC **TODO:**
# MAGIC 1. `clean_txns(df)`: return `df` with duplicate `transaction_id`s dropped, `txn_time` parsed safely from `txn_ts`,
# MAGIC    rows with a null `txn_time` removed, and `txn_date` added. (Same 4 steps as Day 2, without the file filter.)
# MAGIC 2. `march`: read **only** `transactions_2025_03.csv` (not the late file) with `TXN_DDL`, then clean it.
# MAGIC 3. Save `march` as the managed table `TABLE`.

# COMMAND ----------

def clean_txns(df):
    return df.dropDuplicates(["transaction_id"]).withColumn(
        "txn_time", F.try_to_timestamp(F.col("txn_ts"))
    ).dropna(subset="txn_time").withColumn(
        "txn_date", F.col("txn_time").cast("date")
    )

march = clean_txns(spark.read.format("csv").option("header", "true").schema(TXN_DDL).load(f"{RAW}/transactions_2025_03.csv"))

march.write.mode("overwrite").saveAsTable(TABLE)

# COMMAND ----------

V_CREATED = current_version()
if V_CREATED is not None:
    display(spark.sql(f"DESCRIBE HISTORY {TABLE}"))

# COMMAND ----------

check("march has 48,282 clean rows", march is not None and march.count() == 48_282,
      "read only transactions_2025_03.csv, header True, then clean_txns(...)")
check("the table has 48,282 rows and a txn_date column",
      V_CREATED is not None
      and spark.table(TABLE).count() == 48_282 and "txn_date" in spark.table(TABLE).columns,
      "march.write.mode('overwrite').saveAsTable(TABLE)")
check("the table is at version 0", V_CREATED == 0, "re-run from Part 0, which drops the table first")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 2: Upsert the late file with MERGE
# MAGIC
# MAGIC About 3% of March sales showed up in April, in `transactions_2025_03_late.csv`. You cannot just append it:
# MAGIC if the same file is loaded twice (a retry, a re-run), appending duplicates every row. **MERGE** matches on a key:
# MAGIC
# MAGIC ```python
# MAGIC (DeltaTable.forName(spark, TABLE).alias("t")
# MAGIC     .merge(source.alias("s"), "t.key = s.key")
# MAGIC     .whenMatchedUpdateAll()      # key already there: overwrite it with the new values
# MAGIC     .whenNotMatchedInsertAll()   # key is new: insert it
# MAGIC     .execute())
# MAGIC ```
# MAGIC
# MAGIC Update-or-insert is called an **upsert**. Running it twice gives the same result as running it once, which is
# MAGIC called **idempotent**, and it is the property every pipeline step should have.
# MAGIC
# MAGIC **TODO:**
# MAGIC 1. `late`: read `transactions_2025_03_late.csv` with `TXN_DDL` and clean it.
# MAGIC 2. `upsert(source)`: MERGE `source` into `TABLE` on `transaction_id`, as above.
# MAGIC 3. Call `upsert(late)` once.

# COMMAND ----------

late = clean_txns(spark.read.format("csv").option("header", "true").schema(TXN_DDL).load(f"{RAW}/transactions_2025_03_late.csv"))


def upsert(source):
    return (DeltaTable.forName(spark, TABLE).alias("t")
            .merge(source.alias("s"), "t.transaction_id = s.transaction_id")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute())

upsert(late)

# COMMAND ----------

check("late has 1,483 clean rows (1,503 raw)", late is not None and late.count() == 1_483,
      "same read and clean_txns as March, different file name")
check("the table has 49,765 rows after the MERGE", spark.table(TABLE).count() == 49_765,
      "48,282 + 1,483: the late rows are all new keys, so they are all inserts")
check("the newest version is a MERGE", spark.sql(f"DESCRIBE HISTORY {TABLE} LIMIT 1").first()["operation"] == "MERGE",
      "DeltaTable.forName(spark, TABLE).alias('t').merge(...)...execute()")

# COMMAND ----------

# MAGIC %md
# MAGIC Now the retry: the scheduler ran the job again with the same file. Run this cell (given).

# COMMAND ----------

upsert(late)
check("still 49,765 rows after loading the same file twice", spark.table(TABLE).count() == 49_765,
      "if this grew, you appended instead of merging, or the merge condition is wrong")

# COMMAND ----------

# MAGIC %md
# MAGIC **Think about it (no code):** `clean_txns` drops duplicate `transaction_id`s **before** the MERGE. What would
# MAGIC happen if the late file had two rows with the same new key? And two rows with a key that is already in the
# MAGIC table? (Answer: the first case inserts both, silently creating a duplicate. The second fails, because MERGE
# MAGIC refuses to update one target row from two source rows.) Always deduplicate the source.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 3: A corrections file, in SQL
# MAGIC
# MAGIC Finance sends corrections: some transactions were **voided** (delete them) and some totals were wrong (update
# MAGIC them). A correction for a transaction you don't have should be ignored, not inserted.
# MAGIC
# MAGIC MERGE clauses can have extra conditions, and they are tried in order:
# MAGIC
# MAGIC ```sql
# MAGIC MERGE INTO target t
# MAGIC USING source s
# MAGIC ON t.key = s.key
# MAGIC WHEN MATCHED AND <condition> THEN DELETE
# MAGIC WHEN MATCHED THEN UPDATE SET t.col = s.col
# MAGIC -- no WHEN NOT MATCHED clause: unmatched source rows are ignored
# MAGIC ```
# MAGIC
# MAGIC **TODO:** write `CORRECTIONS_SQL`, a MERGE from the view `corrections_v` into `{TABLE}` that deletes rows where
# MAGIC `is_void` is true and updates `total_amount` for the others. The next cell runs it once.

# COMMAND ----------

corrections = spark.createDataFrame(
    [("T00100001", None, True), ("T00100002", None, True),
     ("T00100003", 10.00, False), ("T00100004", 20.00, False), ("T00100005", 30.00, False),
     ("T09999999", 99.99, False)],  # unknown transaction: must be ignored
    "transaction_id STRING, total_amount DOUBLE, is_void BOOLEAN",
)
corrections.createOrReplaceTempView("corrections_v")
V_BEFORE_CORRECTIONS = current_version()
ORIGINAL_T3 = spark.table(TABLE).filter("transaction_id = 'T00100003'").first()["total_amount"]

CORRECTIONS_SQL = f"""
MERGE INTO {TABLE} t
USING corrections_v c
ON t.transaction_id = c.transaction_id
WHEN MATCHED AND c.is_void = TRUE THEN DELETE
WHEN MATCHED THEN UPDATE SET t.total_amount = c.total_amount
"""

# COMMAND ----------

try:
    display(spark.sql(CORRECTIONS_SQL))  # MERGE returns how many rows it updated, deleted and inserted
except Exception as e:
    print(f"{type(e).__name__}: {str(e)[:300]}")

# COMMAND ----------

_t = spark.table(TABLE)
check("49,763 rows: the 2 voided transactions are gone", _t.count() == 49_763,
      "WHEN MATCHED AND c.is_void THEN DELETE, written before the UPDATE clause")
_fixed = {r["transaction_id"]: r["total_amount"]
          for r in _t.filter(F.col("transaction_id").isin("T00100003", "T00100004", "T00100005")).collect()}
check("3 totals corrected to 10, 20 and 30", _fixed == {"T00100003": 10.0, "T00100004": 20.0, "T00100005": 30.0},
      "WHEN MATCHED THEN UPDATE SET t.total_amount = c.total_amount")
check("the unknown transaction T09999999 was not inserted", _t.filter("transaction_id = 'T09999999'").count() == 0,
      "remove any WHEN NOT MATCHED clause")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 4: Time travel and rollback
# MAGIC
# MAGIC Bad news: Finance sent that corrections file by mistake. Delta keeps the old versions, so you can **read** the
# MAGIC table as it was, and **restore** it.
# MAGIC
# MAGIC ```sql
# MAGIC SELECT * FROM my_table VERSION AS OF 3               -- or TIMESTAMP AS OF '2026-12-10 09:00'
# MAGIC RESTORE TABLE my_table TO VERSION AS OF 3            -- adds a NEW version that equals version 3
# MAGIC ```
# MAGIC In Python: `spark.read.option("versionAsOf", 3).table("my_table")`.
# MAGIC
# MAGIC `V_BEFORE_CORRECTIONS` (set in Part 3) holds the version just before the corrections.
# MAGIC
# MAGIC **TODO:**
# MAGIC 1. `before`: the table as it was at `V_BEFORE_CORRECTIONS`.
# MAGIC 2. `deleted_rows`: rows in `before` whose `transaction_id` is no longer in the current table (Day 2's anti join).
# MAGIC 3. (After the first check cell) restore the table to `V_BEFORE_CORRECTIONS`.

# COMMAND ----------

before = spark.read.option("versionAsOf", V_BEFORE_CORRECTIONS).table(TABLE)

deleted_rows = before.join(spark.table(TABLE), on="transaction_id", how="left_anti")

# deleted_rows.show()

# COMMAND ----------

check("before has 49,765 rows", before is not None and before.count() == 49_765,
      "VERSION AS OF {V_BEFORE_CORRECTIONS}, or the versionAsOf option")
check("deleted_rows finds T00100001 and T00100002",
      deleted_rows is not None
      and sorted(r["transaction_id"] for r in deleted_rows.collect()) == ["T00100001", "T00100002"],
      "before.join(spark.table(TABLE), 'transaction_id', 'left_anti')")

# COMMAND ----------

# MAGIC %md
# MAGIC **Why check `deleted_rows` before restoring?** It is a **lazy** DataFrame (Day 1: transformations vs actions).
# MAGIC It stores the recipe, not the rows, so every action re-reads the *current* table. Once you restore, the two rows
# MAGIC are back and `deleted_rows` comes back empty. To keep a result, write it to a table first (an audit table, say).
# MAGIC
# MAGIC **TODO:** now restore the table to `V_BEFORE_CORRECTIONS`.

# COMMAND ----------

spark.sql(f"RESTORE TABLE {TABLE} TO VERSION AS OF {V_BEFORE_CORRECTIONS}")

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {TABLE}").select("version", "operation", "operationMetrics"))

# COMMAND ----------

_t = spark.table(TABLE)
check("after the restore: 49,765 rows and T00100003 has its original total",
      _t.count() == 49_765 and _t.filter("transaction_id = 'T00100003'").first()["total_amount"] == ORIGINAL_T3,
      "spark.sql(f'RESTORE TABLE {TABLE} TO VERSION AS OF {V_BEFORE_CORRECTIONS}')")
check("the newest version is a RESTORE, not a deleted history",
      spark.sql(f"DESCRIBE HISTORY {TABLE} LIMIT 1").first()["operation"] == "RESTORE",
      "RESTORE adds a version: versions after it stay in the log")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 5: Schema enforcement, then schema evolution
# MAGIC
# MAGIC On Day 2, June's extra column `payment_method` silently vanished because your schema had 7 columns. Delta is
# MAGIC stricter: a write whose columns don't match the table is **rejected**. That is **schema enforcement**, and it
# MAGIC protects the table from a broken upstream file.
# MAGIC
# MAGIC When the change is wanted, you allow it explicitly with `.option("mergeSchema", "true")`. That is **schema
# MAGIC evolution**: the new column is added, and older rows get `null` in it.
# MAGIC
# MAGIC **TODO:**
# MAGIC 1. `JUN_DDL`: `TXN_DDL` plus `payment_method STRING`.
# MAGIC 2. `june`: read `transactions_2025_06.csv` with `JUN_DDL` and clean it.
# MAGIC 3. Run the given cell after it and read the error.
# MAGIC 4. Then append `june` to the table **with** schema evolution.

# COMMAND ----------

JUN_DDL = (f"{TXN_DDL}, payment_method STRING")

june = clean_txns(spark.read.format("csv").option("header", "true").schema(JUN_DDL).load(f"{RAW}/transactions_2025_06.csv"))

# COMMAND ----------

# Given: try a plain append and read the error.
if "payment_method" in spark.table(TABLE).columns:
    print("The table already has payment_method: re-run from Part 0 to see the error.")
else:
    try:
        june.write.mode("append").saveAsTable(TABLE)
        print("Unexpected: the append worked. Does june have the payment_method column?")
    except Exception as e:
        print(f"Rejected, as expected.\n{type(e).__name__}: {str(e)[:400]}")

# COMMAND ----------

june.write.mode("append").option("mergeSchema", "true").saveAsTable(TABLE)
# display(spark.sql(f"DESCRIBE HISTORY {TABLE}"))

# COMMAND ----------

_t = spark.table(TABLE)
check("june has 49,772 clean rows", june is not None and june.count() == 49_772,
      "read with JUN_DDL, then clean_txns(...)")
check("the table has 99,537 rows (March + late + June)", _t.count() == 99_537,
      "49,765 + 49,772: .write.mode('append').option('mergeSchema', 'true').saveAsTable(TABLE)")
check("payment_method was added, null for March and filled for June",
      "payment_method" in _t.columns
      and _t.filter("month(txn_date) = 3 AND payment_method IS NOT NULL").count() == 0
      and {r["payment_method"] for r in _t.filter("month(txn_date) = 6").select("payment_method").distinct().collect()}
      == {"card", "cash", "mobile"},
      "if June shows nulls, check the column name in JUN_DDL")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 6: Table maintenance (given, just run it and read)
# MAGIC
# MAGIC Every write adds small files. Over time, many small files make reads slow.
# MAGIC - **`OPTIMIZE`** rewrites small files into fewer large ones. It changes the files, not the data, so it adds a version.
# MAGIC - **`VACUUM`** deletes files that no version newer than the retention period (default 7 days) still needs. After
# MAGIC   it runs, you can no longer time travel past that point. That is the tradeoff: storage cost vs. how far back you
# MAGIC   can go. (Don't run it here; on a new table there is nothing to remove.)
# MAGIC - **Liquid clustering** (`CLUSTER BY (store_id)`) lays data out by columns you often filter on. It is the modern
# MAGIC   replacement for partitioning plus `ZORDER`. On Unity Catalog managed tables, **predictive optimization** can run
# MAGIC   `OPTIMIZE` and `VACUUM` for you.
# MAGIC
# MAGIC Look at `numFiles` before and after, and find the `OPTIMIZE` row in the history.

# COMMAND ----------

print("files before:", spark.sql(f"DESCRIBE DETAIL {TABLE}").first()["numFiles"])
display(spark.sql(f"OPTIMIZE {TABLE}"))
print("files after: ", spark.sql(f"DESCRIBE DETAIL {TABLE}").first()["numFiles"])
display(spark.sql(f"DESCRIBE HISTORY {TABLE}").select("version", "timestamp", "operation"))

# COMMAND ----------

_ops = [r["operation"] for r in spark.sql(f"DESCRIBE HISTORY {TABLE}").collect()]
check("the history tells the whole story: 3 MERGEs and a RESTORE",
      _ops.count("MERGE") == 3 and "RESTORE" in _ops,
      "late file, the retry, the corrections, then the rollback. Re-run from Part 0 if a step ran twice")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Self-test (answer out loud, as in an interview)
# MAGIC 1. Why is MERGE safer than append for loading a late or re-sent file? What does "idempotent" mean, and why must
# MAGIC    you deduplicate the source first?
# MAGIC 2. How does Delta time travel work, and what limits how far back you can go?
# MAGIC 3. What is the difference between schema enforcement and schema evolution? When would you want each?