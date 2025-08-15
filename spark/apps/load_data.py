import os
from pyspark.sql import SparkSession


def load_data():
    spark = SparkSession.builder.appName("load_data").getOrCreate()

    COUNTRIES_PATH = os.getenv(
        "COUNTRIES_PATH", "hdfs://namenode:8020/data/trusted/countries/parquet"
    )
    CURRENCIES_PATH = os.getenv(
        "CURRENCIES_PATH", "hdfs://namenode:8020/data/trusted/currencies/parquet"
    )

    MYSQL_HOST = os.getenv("MYSQL_HOST", "mysql")
    MYSQL_PORT = os.getenv("MYSQL_PORT", "3306")
    MYSQL_DB = os.getenv("MYSQL_DATABASE", "lighthouse_project")
    MYSQL_USER = os.getenv("MYSQL_USER")
    MYSQL_PASS = os.getenv("MYSQL_PASSWORD")

    if not (MYSQL_USER and MYSQL_PASS):
        raise RuntimeError("Missing MYSQL_USER/MYSQL_PASSWORD in environment variables")

    jdbc_url = (
        f"jdbc:mysql://{MYSQL_HOST}:{MYSQL_PORT}/{MYSQL_DB}"
        "?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC"
    )

    props = {
        "user": MYSQL_USER,
        "password": MYSQL_PASS,
        "driver": "com.mysql.cj.jdbc.Driver",
        "rewriteBatchedStatements": "true",
    }

    countries_df = spark.read.parquet(COUNTRIES_PATH)
    currency_df = spark.read.parquet(CURRENCIES_PATH)
    countries_df.printSchema()
    currency_df.printSchema()
    print("countries count =", countries_df.count())
    print("currency count  =", currency_df.count())
    (
        countries_df.coalesce(1)
        .write.mode("overwrite")
        .option("truncate", "true")
        .option("batchsize", "5000")
        .jdbc(jdbc_url, "countries", properties=props)
    )

    (
        currency_df.coalesce(1)
        .write.mode("overwrite")
        .option("truncate", "true")
        .option("batchsize", "5000")
        .jdbc(jdbc_url, "country_currency", properties=props)
    )
    print("Data loaded successfully to MySQL")
    spark.stop()


if __name__ == "__main__":
    load_data()
