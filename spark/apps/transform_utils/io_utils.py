import os
from pyspark.sql import SparkSession


def read_parquet(spark: SparkSession, path: str):
    try:
        df = spark.read.parquet(path)
        print(f"Reading Parquet successfully. Rows: {df.count()}")
        return df
    except Exception as e:
        print(f"Error reading Parquet: {e}")
        return None


def write_df(df, path, format="csv"):
    if format == "csv":
        df.coalesce(1).write.mode("overwrite").option("header", True).option(
            "encoding", "utf-8"
        ).csv(path)
    elif format == "parquet":
        df.write.mode("overwrite").parquet(path)
