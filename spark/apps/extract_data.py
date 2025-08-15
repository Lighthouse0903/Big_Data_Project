from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_json


def extract_data():
    spark = (
        SparkSession.builder.appName("extract_data")
        .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020")
        .getOrCreate()
    )
    input_path = "hdfs://namenode:8020/data/raw/countries"
    output_csv_path = "hdfs://namenode:8020/data/foundation/countries_csv"
    output_parquet_path = "hdfs://namenode:8020/data/foundation/countries_parquet"

    try:
        df = spark.read.json(input_path).cache()
        row_count = df.count()
        print(f"Reading JSON successfully. Rows: {row_count}")
    except Exception as e:
        print(f"Error reading JSON with Spark: {e}")
        spark.stop()
        return

    try:
        df.write.mode("overwrite").parquet(output_parquet_path)
        print(f"Saved parquet data to {output_parquet_path}. Row count: {row_count}")
        df_parquet = spark.read.parquet(output_parquet_path)
        df_parquet.printSchema()
        df_parquet.show(1, truncate=False)
    except Exception as e:
        print(f"Error writing parquet: {e}")

    try:
        df_csv = df.select(
            *[
                (
                    to_json(col(c)).alias(c)
                    if dtyp.startswith(("struct", "array", "map"))
                    else col(c)
                )
                for c, dtyp in df.dtypes
            ]
        )
        df_csv.coalesce(1).write.mode("overwrite").option("header", True).option(
            "quote", '"'
        ).option("escape", '"').option("multiLine", True).csv(output_csv_path)

        print(f"Saved CSV to {output_csv_path}. Row count: {row_count}")
        df_csv_read = spark.read.option("header", True).csv(output_csv_path)
        df_csv_read.printSchema()
        df_csv_read.show(1, truncate=False)
    except Exception as e:
        print(f"Error writing CSV: {e}")
    finally:
        spark.stop()
        print("Stopped Spark")


if __name__ == "__main__":
    extract_data()
