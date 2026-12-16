"""Day 5 pipeline source (SOLUTION). Databricks runs this file as a PIPELINE: do not run it like a notebook.

Open `day05_quality_governance` first: it explains each TODO and checks your work.
You only DEFINE tables here. Databricks works out the order, checkpoints and retries.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

RAW = "/Volumes/workspace/retail/raw"
LANDING = "/Volumes/workspace/retail/landing/day05"

# ---------------------------------------------------------------- rules (given)
# Each rule is a SQL condition that a GOOD row meets. Every rule is written so it is
# true or false, never null: that is why valid_total starts with IS NOT NULL.
DROP_RULES = {
    "valid_time": "txn_time IS NOT NULL",
    "valid_total": "total_amount IS NOT NULL AND total_amount >= 0",
    "known_store": "region IS NOT NULL",
}


# -------------------------------------------------------------- helpers (given)
def typed_txns():
    """Day 4's to_silver steps plus a store lookup, but bad rows are KEPT so rules can judge them."""
    stores = (
        spark.read.option("header", "true")
        .schema("store_id STRING, store_name STRING, state STRING, region STRING, "
                "brand STRING, opened_date DATE")
        .csv(f"{RAW}/stores.csv")
        .select("store_id", "region")
    )
    return (
        spark.readStream.table("dq_bronze_txns")
        .withColumns({
            "fuel_gallons": F.col("fuel_gallons").cast("double"),
            "total_amount": F.col("total_amount").cast("double"),
            "item_count": F.col("item_count").cast("int"),
            "txn_time": F.try_to_timestamp(F.col("txn_ts")),
        })
        .withColumn("txn_date", F.col("txn_time").cast("date"))
        .dropDuplicates(["transaction_id"])
        .join(stores, "store_id", "left")  # unknown store -> region is null
        .drop("_rescued_data", "_ingested_at")
    )


def failed_rules():
    """A text column naming every rule the row breaks, such as 'valid_total, known_store'."""
    return F.concat_ws(
        ", ", *[F.when(~F.expr(rule), F.lit(name)) for name, rule in DROP_RULES.items()]
    )


# ---------------------------------------------------------------------- bronze
@dp.table(name="dq_bronze_txns", comment="Raw transactions, exactly as received")
def dq_bronze_txns():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .load(LANDING)
        .select(
            "*",
            F.col("_metadata.file_path").alias("_source_file"),
            F.current_timestamp().alias("_ingested_at"),
        )
    )


# ---------------------------------------------------------------------- silver
@dp.table(name="dq_silver_txns", comment="One clean, typed row per transaction")
@dp.expect_all_or_drop(DROP_RULES)
@dp.expect("has_loyalty_id", "loyalty_id IS NOT NULL")
def dq_silver_txns():
    return typed_txns()


# ------------------------------------------------------------------ quarantine
@dp.table(name="dq_quarantine_txns", comment="Rejected transactions and the rules they broke")
def dq_quarantine_txns():
    return typed_txns().withColumn("failed_rules", failed_rules()).filter("failed_rules != ''")


# ------------------------------------------------------------------------ gold
@dp.materialized_view(name="dq_gold_daily_store", comment="Daily sales per store")
@dp.expect_or_fail("has_sales", "txn_count > 0")
def dq_gold_daily_store():
    return (
        spark.read.table("dq_silver_txns")
        .groupBy("txn_date", "store_id", "region")
        .agg(
            F.count("*").alias("txn_count"),
            F.round(F.sum("total_amount"), 2).alias("revenue"),
        )
    )
