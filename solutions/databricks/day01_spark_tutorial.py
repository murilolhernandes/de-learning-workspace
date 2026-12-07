# Databricks notebook source
# MAGIC %md
# MAGIC # SOLUTION: Day 1, Spark tutorial in Databricks
# MAGIC Off limits until you have asked for a hint, then a bigger hint.

# COMMAND ----------

CATALOG = "workspace"
SCHEMA = "retail"
RAW = f"/Volumes/{CATALOG}/{SCHEMA}/raw"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.raw")

# COMMAND ----------

def check(label, ok, hint=""):
    print(("PASS  " if ok else "FAIL  ") + label + ("" if ok else f"\n      hint: {hint}"))

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType

# Part 2
transactions_schema = StructType([
    StructField("transaction_id", StringType(), True),
    StructField("store_id", StringType(), True),
    StructField("txn_ts", StringType(), True),
    StructField("loyalty_id", StringType(), True),
    StructField("fuel_gallons", DoubleType(), True),
    StructField("item_count", IntegerType(), True),
    StructField("total_amount", DoubleType(), True),
])
jan = spark.read.csv(f"{RAW}/transactions_2025_01.csv", header=True, schema=transactions_schema)

# COMMAND ----------

# Part 3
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

# Part 4
large = jan.filter(F.col("total_amount") >= 50)
no_loyalty = jan.filter(F.col("loyalty_id").isNull())
with_ts = jan.withColumn(
    "txn_time", F.try_to_timestamp(F.col("txn_ts"), F.lit("yyyy-MM-dd HH:mm:ss"))
)
bad_ts = with_ts.filter(F.col("txn_time").isNull())
deduped = jan.dropDuplicates(["transaction_id"])

# COMMAND ----------

# Part 5
sales_by_store = (
    jan.groupBy("store_id")
    .agg(F.count("*").alias("txn_count"), F.round(F.sum("total_amount"), 2).alias("revenue"))
    .orderBy(F.col("revenue").desc())
)

# COMMAND ----------

# Part 6
jan.createOrReplaceTempView("jan_transactions")
sales_by_store_sql = """
SELECT store_id,
       COUNT(*)                     AS txn_count,
       ROUND(SUM(total_amount), 2)  AS revenue
FROM jan_transactions
GROUP BY store_id
ORDER BY revenue DESC
"""

# COMMAND ----------

# Part 7
BRONZE_TABLE = f"{CATALOG}.{SCHEMA}.bronze_transactions_jan"
jan.write.mode("overwrite").saveAsTable(BRONZE_TABLE)
display(spark.sql(f"DESCRIBE HISTORY {BRONZE_TABLE}"))
