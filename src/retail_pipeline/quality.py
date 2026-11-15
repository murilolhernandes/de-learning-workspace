"""Data quality checks (Week 4)."""

from pyspark.sql import DataFrame, functions as F

def null_rate(df, column):
    return df.agg(F.coalesce(F.avg(F.col(column).isNull().cast("int")), F.lit(0.0))).first()[0]


def duplicate_count(df, key_columns):
    return df.groupBy(key_columns).count().filter(F.col("count") > 1).agg(F.coalesce(F.sum("count"), F.lit(0.0))).first()[0]


def orphan_count(child_df, parent_df, key):
    return child_df.filter(F.col(key).isNotNull()).join(parent_df, on=key, how="left_anti").count()
