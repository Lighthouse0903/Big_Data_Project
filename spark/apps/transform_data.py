from pyspark.sql import SparkSession, DataFrame
from functools import reduce
from pyspark.sql.functions import (
    col,
    lit,
    udf,
    concat_ws,
    to_json,
)
from pyspark.sql.types import StructType, ArrayType, MapType, StringType


import uuid

NAMESPACE_UUID = uuid.UUID("9a5963f8-5a5c-4b8c-aa46-1068af074546")


def generate_uuid(name):
    if not name:
        return None
    return str(uuid.uuid5(NAMESPACE_UUID, name))


APPLY_COLS = [
    "Quoc_gia_id",
    "name",
    "name1",
    "Ten_chinh_thuc",
    "Ten_thuong_dung",
    "ccn3",
    "cca3",
    "independent",
    "status",
    "capital",
    "altSpellings",
    "region",
    "area",
    "Ban_do",
    "Mui_gio",
    "continents",
    "Quoc_ky",
    "Vi_do",
    "Kinh_do",
    "languages",
    "Su_dung_tieng_anh",
    "startOfWeek",
]

RENAME_MAPS = {
    "Quoc_gia_id": "Quoc_gia_id",
    "name": "Quoc_gia",
    "name1": "Ten_ghep",
    "Ten_chinh_thuc": "Ten_chinh_thuc",
    "Ten_thuong_dung": "Ten_thuong_dung",
    "ccn3": "Ma_ccn3",
    "cca3": "Ma_cca3",
    "independent": "Doc_lap",
    "status": "Trang_thai",
    "capital": "Thu_do",
    "altSpellings": "Ten_goi_khac",
    "region": "Khu_vuc",
    "area": "Dien_tich",
    "Ban_do": "Ban_do",
    "Mui_gio": "Mui_gio",
    "continents": "Luc_dia",
    "Quoc_ky": "Quoc_ky",
    "Vi_do": "Vi_do",
    "Kinh_do": "Kinh_do",
    "languages": "Ngon_ngu",
    "Su_dung_tieng_anh": "Su_dung_tieng_anh",
    "startOfWeek": "Ngay_dau_tuan",
}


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


def handle_nested_fields(df):
    if "altSpellings" in df.columns:
        df = df.withColumn("altSpellings", concat_ws(" | ", col("altSpellings")))
    if "capital" in df.columns:
        df = df.withColumn("capital", concat_ws(" | ", col("capital")))
    if "latlng" in df.columns:
        df = df.withColumn("Vi_do", col("latlng")[0].cast("double"))
        df = df.withColumn("Kinh_do", col("latlng")[1].cast("double"))
    if (
        isinstance(df.schema["languages"].dataType, StructType)
        and "eng" in df.schema["languages"].dataType.fieldNames()
    ):
        df = df.withColumn("Su_dung_tieng_anh", col("languages.eng").isNotNull())
    else:
        df = df.withColumn("Su_dung_tieng_anh", lit(False))
    if "translations" in df.columns and isinstance(
        df.schema["translations"].dataType, StructType
    ):
        translation_fields = df.schema["translations"].dataType.names
        for lang in translation_fields:
            df = df.withColumn(
                f"translation_{lang}", to_json(col(f"translations.{lang}"))
            )
        df = df.withColumn("translation", to_json("translations"))
    if "maps" in df.columns:
        df = df.withColumn("Ban_do", col("maps.googleMaps"))
        df = df.withColumn("maps", to_json("maps"))
    if "flags" in df.columns:
        df = df.withColumn("Quoc_ky", col("flags.svg"))
        df = df.withColumn("flags", to_json("flags"))
    if "timezones" in df.columns:
        df = df.withColumn("Mui_gio", col("timezones")[0])
        df = df.withColumn("timezones", to_json("timezones"))
    if "continents" in df.columns:
        df = df.withColumn("continents", concat_ws(" | ", col("continents")))
    return df


def flatten_all_structs(df):
    for field in df.schema.fields:
        if isinstance(
            field.dataType,
            (StructType, ArrayType, MapType),
        ):
            df = df.withColumn(field.name, to_json(col(field.name)))
    return df


def rename_column(df):
    for old, new in RENAME_MAPS.items():
        if old in df.columns:
            df = df.withColumnRenamed(old, new)
    return df


input_path = "hdfs://namenode:8020/data/foundation/countries_parquet"
output_csv_countries_path = "hdfs://namenode:8020/data/trusted/countries/csv"
output_parquet_countries_path = "hdfs://namenode:8020/data/trusted/countries/parquet"
output_csv_currency_path = "hdfs://namenode:8020/data/trusted/currencies/csv"
output_parquet_currency_path = "hdfs://namenode:8020/data/trusted/currencies/parquet"

generate_uuid_udf = udf(generate_uuid, StringType())


def transform_data():
    spark = SparkSession.builder.appName("transform_data").getOrCreate()
    df = read_parquet(spark, input_path)
    if df is None:
        spark.stop()
        return
    if "name" in df.columns and isinstance(df.schema["name"].dataType, StructType):
        df = df.withColumn(
            "name1", concat_ws(" - ", col("name.common"), col("name.official"))
        )
        df = df.withColumn("name", to_json("name"))
    else:
        df = df.withColumn("name1", col("name"))
    df = df.withColumn("Quoc_gia_id", generate_uuid_udf("name1"))
    df = handle_nested_fields(df)
    currency_fields = df.select("currencies").schema.fields[0].dataType.fields
    currency_dfs = []
    for field in currency_fields:
        code = field.name
        currency_df = df.select(
            col("Quoc_gia_id"),
            lit(code).alias("Currency_code"),
            col(f"currencies.{code}.name").alias("Currency_name"),
            col(f"currencies.{code}.symbol").alias("Currency_symbol"),
        ).filter(col(f"currencies.{code}.name").isNotNull())
        currency_dfs.append(currency_df)
    df_currency = reduce(DataFrame.unionByName, currency_dfs)
    df_currency.printSchema()
    df_currency.show(truncate=False)

    df = flatten_all_structs(df)
    df = df.select([c for c in APPLY_COLS if c in df.columns])
    df = rename_column(df)
    df.printSchema()
    df.show(truncate=False)
    write_df(df, output_csv_countries_path, format="csv")
    write_df(df, output_parquet_countries_path, format="parquet")
    write_df(df_currency, output_csv_currency_path, format="csv")
    write_df(
        df_currency,
        output_parquet_currency_path,
        format="parquet",
    )
    print("Transform completed.")


if __name__ == "__main__":
    transform_data()
