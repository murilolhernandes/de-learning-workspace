# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Simulator: a new day of sales
# MAGIC
# MAGIC **Goal:** each run invents the **next** day of sales, hides a few problems in it and delivers it as a new file.
# MAGIC It also writes down what it hid, so you can prove that your pipeline caught every problem. On Day 6 a job will run
# MAGIC it on a schedule.
# MAGIC
# MAGIC **Do this after Day 5.** Parts 1-5 work without it, but Part 6 sends a file through your Day 5 pipeline.
# MAGIC
# MAGIC | Part | Who | What |
# MAGIC |---|---|---|
# MAGIC | 1 | You | Work out which day comes next |
# MAGIC | 2 | You | Invent a clean day of sales |
# MAGIC | 3 | You | Plant problems and count them |
# MAGIC | 4 | Given | Weather for the same day |
# MAGIC | 5 | You | Deliver the files and log the delivery |
# MAGIC | 6 | Given | Reconcile: did the pipeline catch exactly what you planted? |
# MAGIC
# MAGIC **How it works:** same as the other days. Replace each `None` or TODO, run the check cell, look for `PASS`. Ask Claude
# MAGIC for a hint before you open the solution in `solutions/databricks/`.
# MAGIC
# MAGIC **Why pandas here and not Spark?** One day is about 1,650 rows. That fits easily on one machine, pandas writes one
# MAGIC neatly named file, and a fixed seed gives the same file every time. Spark is for the pipeline that reads it.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 0: Setup (given, just run it)
# MAGIC
# MAGIC Files go to their own folder, `landing/simulator`, so nothing here touches your Day 4 tables or the website.

# COMMAND ----------

import datetime as dt
import os

import numpy as np
import pandas as pd
from pyspark.sql import functions as F

CATALOG = "workspace"
SCHEMA = "retail"
RAW = f"/Volumes/{CATALOG}/{SCHEMA}/raw"
LANDING = f"/Volumes/{CATALOG}/{SCHEMA}/landing/simulator"
SIM_LOG = f"{CATALOG}.{SCHEMA}.sim_deliveries"

START_DATE = dt.date(2025, 7, 1)  # the real files end on 2025-06-30
COLUMNS = ["transaction_id", "store_id", "txn_ts", "loyalty_id", "fuel_gallons", "item_count",
           "total_amount", "payment_method"]
LOG_SCHEMA = ("sim_date DATE, file_name STRING, good_rows INT, duplicates INT, bad_timestamps INT, "
              "unknown_stores INT, delivered_at TIMESTAMP")


def check(label, ok, hint=""):
    print(("PASS  " if ok else "FAIL  ") + label + ("" if ok else f"\n      hint: {hint}"))


def rng_for(sim_date):
    """Random numbers that depend only on the date: the same day always gives the same file."""
    return np.random.default_rng(int(sim_date.strftime("%Y%m%d")))


spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.landing")
os.makedirs(f"{LANDING}/transactions", exist_ok=True)
os.makedirs(f"{LANDING}/weather", exist_ok=True)
STORE_IDS = pd.read_csv(f"{RAW}/stores.csv")["store_id"].tolist()
print(len(STORE_IDS), "stores")  # should print 50

# To start over from July 1, uncomment these two lines, run this cell once, then comment them out again:
# spark.sql(f"DROP TABLE IF EXISTS {SIM_LOG}")
# dbutils.fs.rm(LANDING, True)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 1: Which day comes next?
# MAGIC
# MAGIC A scheduled job has no memory, so the simulator keeps its own: the table `sim_deliveries` gets one row per
# MAGIC delivered day.
# MAGIC
# MAGIC **TODO 1:** write `next_sim_date()`:
# MAGIC 1. If the table `SIM_LOG` does not exist yet, return `START_DATE`.
# MAGIC 2. Otherwise return the day after the latest `sim_date` in it.
# MAGIC
# MAGIC Useful: `spark.catalog.tableExists(name)`, `F.max`, `.first()[0]`, and `dt.timedelta(days=1)`.

# COMMAND ----------

def next_sim_date():
    if not spark.catalog.tableExists(SIM_LOG):
        return START_DATE
    latest = spark.table(SIM_LOG).agg(F.max("sim_date")).first()[0]
    return latest + dt.timedelta(days=1)

# COMMAND ----------

_next = next_sim_date()
_delivered = spark.table(SIM_LOG).count() if spark.catalog.tableExists(SIM_LOG) else 0
check("the next day is the first one not delivered yet",
      _next == START_DATE + dt.timedelta(days=_delivered),
      "no log table: START_DATE. Otherwise: max(sim_date) plus one day")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 2: Invent a clean day
# MAGIC
# MAGIC `rng` makes whole columns of random values at once. The pieces you need:
# MAGIC
# MAGIC ```python
# MAGIC rng.choice(["a", "b", "c"], n)            # n picks from a list
# MAGIC rng.integers(0, 10, n)                    # n whole numbers from 0 to 9
# MAGIC rng.random(n) < 0.7                       # n True/False values, True about 70% of the time
# MAGIC np.where(condition, value_if_true, value_if_false)
# MAGIC ```
# MAGIC
# MAGIC **TODO 2:** finish `make_clean_day`. Fuel, items and totals are given. Add these columns:
# MAGIC - `transaction_id`: unique across **all** days, so build it from the date and a counter: `T25070100001`,
# MAGIC   `T25070100002`, ... (`T` + `%y%m%d` + a 5-digit number starting at 1; an f-string with `:05d` pads with zeros)
# MAGIC - `store_id`: a random pick from `STORE_IDS`
# MAGIC - `txn_ts`: a random second of that day, as text like `2025-07-01 14:03:22`. Start from `pd.Timestamp(sim_date)`,
# MAGIC   add `pd.to_timedelta(seconds, unit="s")`, then use `.strftime("%Y-%m-%d %H:%M:%S")`.
# MAGIC - `loyalty_id`: about 40% of rows have one, from `L000001` to `L020000`. The rest are `None`.
# MAGIC - `payment_method`: `card`, `cash` or `mobile`

# COMMAND ----------

def make_clean_day(sim_date, rng):
    n = int(rng.integers(1550, 1751))  # about as many sales per day as the real files

    # Given: fuel, items and totals
    has_fuel = rng.random(n) < 0.7
    gallons = np.where(has_fuel, rng.gamma(6.0, 1.9, n).round(2), 0.0)
    item_count = np.where(has_fuel, rng.integers(0, 5, n), rng.integers(1, 6, n))
    total = (gallons * 3.05 + item_count * rng.uniform(4.0, 12.0, n)).round(2)

    ids = [f"T{sim_date:%y%m%d}{i:05d}" for i in range(1, n + 1)]
    stores = rng.choice(STORE_IDS, n)
    times = pd.Timestamp(sim_date) + pd.to_timedelta(rng.integers(0, 24 * 60 * 60, n), unit="s")
    txn_ts = times.strftime("%Y-%m-%d %H:%M:%S")
    members = [f"L{i:06d}" for i in rng.integers(1, 20_001, n)]
    loyalty = np.where(rng.random(n) < 0.4, members, None)
    payment = rng.choice(["card", "cash", "mobile"], n, p=[0.7, 0.2, 0.1])

    return pd.DataFrame({
        "transaction_id": ids, "store_id": stores, "txn_ts": txn_ts, "loyalty_id": loyalty,
        "fuel_gallons": gallons, "item_count": item_count, "total_amount": total,
        "payment_method": payment,
    })[COLUMNS]

# COMMAND ----------

_day = dt.date(2025, 7, 4)
_c = make_clean_day(_day, rng_for(_day))
_ts = pd.to_datetime(_c["txn_ts"], errors="coerce")
check("between 1,550 and 1,750 sales, and every id is unique",
      1550 <= len(_c) <= 1750 and _c["transaction_id"].is_unique, "one id per row, from a counter")
check("ids start with the date: T25070400001",
      _c["transaction_id"].iloc[0] == "T25070400001", 'f"T{sim_date:%y%m%d}{i:05d}", with i starting at 1')
check("all 50 stores, and no unknown ones", set(_c["store_id"]) == set(STORE_IDS), "rng.choice(STORE_IDS, n)")
check("every sale happens on that day, at different times",
      _ts.notna().all() and set(_ts.dt.date) == {_day} and _ts.dt.hour.nunique() == 24,
      "a day has 24 * 60 * 60 seconds")
check("about 40% have a loyalty id, like L000123",
      0.35 < _c["loyalty_id"].notna().mean() < 0.45
      and _c["loyalty_id"].dropna().astype(str).str.fullmatch(r"L\d{6}").all(),
      "np.where(rng.random(n) < 0.4, made_up_ids, None)")
check("payment_method is card, cash or mobile", set(_c["payment_method"]) == {"card", "cash", "mobile"},
      "rng.choice of the three words")
check("the same day gives exactly the same data", _c.equals(make_clean_day(_day, rng_for(_day))),
      "take every random value from rng, not from np.random")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 3: Plant problems, and count them
# MAGIC
# MAGIC A test is only useful if you know the right answer before you run it. So `add_problems` returns the messy data
# MAGIC **and** the number of each problem.
# MAGIC
# MAGIC `picked` (given) holds 23 **different** row numbers, so no row gets two problems and the counts stay exact.
# MAGIC
# MAGIC **TODO 3:**
# MAGIC 1. Rows `bad_ts`: set `txn_ts` to `"not-a-date"`. Rows `bad_store`: set `store_id` to `"S999"`.
# MAGIC    (`df.loc[row_numbers, "column"] = value` changes several rows at once.)
# MAGIC 2. Rows `dupes`: add a second copy of each to the end, with `pd.concat([...], ignore_index=True)`.
# MAGIC 3. Fill in `planted`. `good_rows` is the number of rows that should reach silver: every original sale except
# MAGIC    the bad timestamps and unknown stores. A duplicated sale still counts **once**.

# COMMAND ----------

def add_problems(clean, rng):
    df = clean.copy()
    picked = rng.choice(len(df), 23, replace=False)
    bad_ts, bad_store, dupes = picked[:8], picked[8:13], picked[13:]

    df.loc[bad_ts, "txn_ts"] = "not-a-date"
    df.loc[bad_store, "store_id"] = "S999"
    df = pd.concat([df, df.loc[dupes]], ignore_index=True)
    planted = {
        "good_rows": len(clean) - len(bad_ts) - len(bad_store),
        "duplicates": len(dupes),
        "bad_timestamps": len(bad_ts),
        "unknown_stores": len(bad_store),
    }
    return df, planted

# COMMAND ----------

_m, _p = add_problems(_c, rng_for(_day))
check("10 extra rows, all exact copies", len(_m) == len(_c) + 10 and _m.duplicated().sum() == 10,
      "pd.concat([df, df.loc[dupes]], ignore_index=True), after the other changes")
check("8 unreadable timestamps and 5 unknown stores",
      (_m["txn_ts"] == "not-a-date").sum() == 8 and (_m["store_id"] == "S999").sum() == 5,
      'df.loc[bad_ts, "txn_ts"] = ...')
check("the counts are right",
      _p == {"good_rows": len(_c) - 13, "duplicates": 10, "bad_timestamps": 8, "unknown_stores": 5},
      "good_rows: start from len(clean) and subtract the two kinds of bad row, not the duplicates")
check("the clean data was not changed", (_c["store_id"] != "S999").all(), "change df, not clean")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 4: Weather for the same day (given, just run it)
# MAGIC
# MAGIC The weather file also stops on June 30. Without new weather, your gold left join would give new days a **null**
# MAGIC temperature, and the website would draw that as 0°F. This uses the same seasonal curve as the original data.

# COMMAND ----------

def make_weather(sim_date, rng):
    season = 18 * np.sin((sim_date.timetuple().tm_yday - 80) / 365 * 2 * np.pi)
    return pd.DataFrame([
        {"region": region, "date": sim_date.isoformat(),
         "temp_f": round(base + season + rng.normal(0, 5), 1),
         "precip_in": round(rng.gamma(1.5, 0.25), 2) if rng.random() < 0.28 else 0.0}
        for region, base in {"East": 52, "South": 62, "West": 58}.items()
    ])


make_weather(_day, rng_for(_day))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 5: Deliver the files, then log the delivery
# MAGIC
# MAGIC **The order matters.** The log row is written **last**. Suppose the run crashes after the files but before the log:
# MAGIC the next run picks the same day again, the seed makes the **same** file under the **same** name, and Auto Loader
# MAGIC skips a file name it has already loaded. Nothing is lost or counted twice. If you logged first, that day could be
# MAGIC marked as delivered and never arrive.
# MAGIC
# MAGIC **TODO 4:** finish `simulate_day()`:
# MAGIC 1. Write `weather`, then `messy`, to the two paths given, with `.to_csv(path, index=False)`.
# MAGIC 2. Append `log_row` to `SIM_LOG`. Make a one-row DataFrame with
# MAGIC    `spark.createDataFrame([log_row], LOG_SCHEMA)`, then write it in **append** mode with `saveAsTable`.

# COMMAND ----------

def simulate_day():
    sim_date = next_sim_date()
    rng = rng_for(sim_date)
    messy, planted = add_problems(make_clean_day(sim_date, rng), rng)
    weather = make_weather(sim_date, rng)

    file_name = f"transactions_{sim_date:%Y_%m_%d}.csv"
    txn_path = f"{LANDING}/transactions/{file_name}"
    weather_path = f"{LANDING}/weather/weather_{sim_date:%Y_%m_%d}.csv"
    log_row = (sim_date, file_name, planted["good_rows"], planted["duplicates"], planted["bad_timestamps"],
               planted["unknown_stores"], dt.datetime.now())

    weather.to_csv(weather_path, index=False)
    messy.to_csv(txn_path, index=False)
    spark.createDataFrame([log_row], LOG_SCHEMA).write.mode("append").saveAsTable(SIM_LOG)

    print(f"delivered {file_name}: {len(messy):,} rows")
    return file_name

# COMMAND ----------

# MAGIC %md
# MAGIC The next cell delivers one new day. **Each time you run it, you get another day.** It only runs once Parts 1-3 work.

# COMMAND ----------

_before = next_sim_date()
_ready = isinstance(_before, dt.date) and _p["good_rows"] is not None and _c["transaction_id"].notna().all()
LAST_FILE = simulate_day() if _ready else None
if not _ready:
    print("Finish TODOs 1-3 first.")

# COMMAND ----------

_path = f"{LANDING}/transactions/{LAST_FILE}"
_arrived = pd.read_csv(_path) if LAST_FILE and os.path.exists(_path) else None
_log = (spark.table(SIM_LOG).filter(F.col("file_name") == LAST_FILE).collect()
        if LAST_FILE and spark.catalog.tableExists(SIM_LOG) else [])
check("the sales file arrived with the right columns",
      _arrived is not None and list(_arrived.columns) == COLUMNS, "messy.to_csv(txn_path, index=False)")
check("the weather file arrived with 3 regions",
      LAST_FILE is not None and os.path.exists(_path.replace("transactions", "weather"))
      and len(pd.read_csv(_path.replace("transactions", "weather"))) == 3,
      "weather.to_csv(weather_path, index=False)")
check("the delivery was logged once", len(_log) == 1, 'write.mode("append").saveAsTable(SIM_LOG)')
check("the log adds up to the file",
      len(_log) == 1 and _arrived is not None
      and _log[0].good_rows + _log[0].duplicates + _log[0].bad_timestamps + _log[0].unknown_stores == len(_arrived),
      "log_row already has the right values: append it as it is")
check("the next run will make the following day",
      _ready and next_sim_date() == _before + dt.timedelta(days=1), "the new log row moves next_sim_date() on")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 6: Did the pipeline catch everything? (given)
# MAGIC
# MAGIC **First finish Day 5, with every check passing.** New files change its tables, so its fixed row counts will no
# MAGIC longer match afterwards.
# MAGIC
# MAGIC 1. Run the next cell. It sends your newest simulated file to the Day 5 landing folder.
# MAGIC 2. Run your Day 5 pipeline (a **normal** run, not a full refresh). These files have a `payment_method` column that
# MAGIC    January and February did not, so the pipeline may restart itself once. That is expected.
# MAGIC 3. Run the check cell after it.
# MAGIC
# MAGIC **Before you look:** how many of the new rows should be in silver, and how many in quarantine?

# COMMAND ----------

if LAST_FILE:
    dbutils.fs.cp(f"{LANDING}/transactions/{LAST_FILE}",
                  f"/Volumes/{CATALOG}/{SCHEMA}/landing/day05/{LAST_FILE}")
    print(f"Sent {LAST_FILE}. Now run the Day 5 pipeline, then the next cell.")

# COMMAND ----------

def rows_from(table, file_name):
    """How many rows of a table came from one delivery."""
    if not file_name or not spark.catalog.tableExists(table):
        return None
    return spark.table(table).filter(F.col("_source_file").endswith("/" + file_name)).count()


if _log:
    _want, _prefix = _log[0], f"{CATALOG}.{SCHEMA}.dq_"
    _hint = "has the Day 5 pipeline finished a normal run since you sent the file?"
    check("bronze kept every row, problems included",
          rows_from(_prefix + "bronze_txns", LAST_FILE) == len(_arrived), _hint)
    check(f"silver has exactly the {_want.good_rows:,} good rows",
          rows_from(_prefix + "silver_txns", LAST_FILE) == _want.good_rows, _hint)
    check(f"quarantine caught all {_want.bad_timestamps + _want.unknown_stores} bad rows",
          rows_from(_prefix + "quarantine_txns", LAST_FILE) == _want.bad_timestamps + _want.unknown_stores, _hint)

# COMMAND ----------

# MAGIC %md
# MAGIC You planted known problems and proved that the pipeline caught all of them. That is a good interview story: "I don't
# MAGIC just hope my quality rules work, I test them with data where I know the right answer."
# MAGIC
# MAGIC **Why the website does not change yet:** it reads the Day 4 gold table, and your Day 4 code has no rule for unknown
# MAGIC stores. Its left join would give `S999` a null region, and the website would show a region called "null". On Day 6
# MAGIC you will connect the simulator, the quality rules and the website's gold table in one scheduled job.
# MAGIC
# MAGIC ## Self-test (answer out loud, as in an interview)
# MAGIC 1. Why does the simulator log the delivery last? What would go wrong if it logged first?
# MAGIC 2. Why use a seed based on the date? How does that make a retry safe?
# MAGIC 3. Why record the planted problems in a table, instead of just looking at the quarantine table afterwards?
