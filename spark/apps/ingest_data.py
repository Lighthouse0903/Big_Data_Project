import json
import time
import sys
import traceback
from pyspark.sql import SparkSession

API_URL = "https://restcountries.com/v3.1/independent?status=true"
HDFS_OUT = "hdfs://namenode:8020/data/raw/countries"


def fetch_json(url: str, retries: int = 3, timeout: int = 20):
    import requests

    last_err = None
    for i in range(retries):
        try:
            r = requests.get(
                url, timeout=timeout, headers={"User-Agent": "airflow-spark/1.0"}
            )
            r.raise_for_status()
            return r.json()
        except Exception as e:
            last_err = e
            print(f"[INGEST][WARN] fetch attempt {i+1}/{retries} failed: {e}")
            if i < retries - 1:
                time.sleep(2 * (i + 1))
    raise RuntimeError(f"Fetch failed after {retries} retries: {last_err}")


def ingest_data():
    print("[INGEST] starting...")
    data = fetch_json(API_URL)
    print(f"[INGEST] fetched {len(data)} records from API")

    spark = (
        SparkSession.builder.appName("Ingest_Data")
        .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020")
        .getOrCreate()
    )

    try:
        df = spark.createDataFrame(data)
        cnt = df.count()
        print(f"[INGEST] rows={cnt}")

        (df.coalesce(1).write.mode("overwrite").json(HDFS_OUT))
        print(f"[INGEST] wrote to {HDFS_OUT}")
        return 0
    finally:
        spark.stop()
        print("[INGEST] spark stopped")


if __name__ == "__main__":
    try:
        rc = ingest_data()
        sys.exit(rc)
    except Exception as e:
        print("[INGEST][ERROR] Unhandled exception:")
        traceback.print_exc()
        sys.exit(1)
