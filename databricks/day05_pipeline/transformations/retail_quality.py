"""Day 5 pipeline source. Databricks runs this file as a PIPELINE: do not run it like a notebook.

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


# ------------------------------------------------------------------ TODO 1: bronze
# Define a streaming table `dq_bronze_txns`: Auto Loader on LANDING (csv, with a header),
# keeping every column and adding _source_file and _ingested_at, as on Day 4.
# No schemaLocation, checkpoint, trigger or toTable: the pipeline handles those.


# ------------------------------------------------------------------ TODO 2: silver
# Define a streaming table `dq_silver_txns` that returns typed_txns(), with:
#   - all DROP_RULES, dropping the rows that break any of them
#   - a warn-only rule "has_loyalty_id": loyalty_id IS NOT NULL


# -------------------------------------------------------------- TODO 3: quarantine
# Define a streaming table `dq_quarantine_txns`: the rows of typed_txns() that break at
# least one rule, plus a `failed_rules` column saying which.


# -------------------------------------------------------------------- TODO 4: gold
# Define a materialized view `dq_gold_daily_store` from `dq_silver_txns` (a normal batch read):
# one row per txn_date, store_id, region with txn_count and revenue (rounded to 2).
# Add a rule "has_sales" (txn_count > 0) that FAILS the update if it is broken.
