from pyspark.sql.functions import col, concat_ws, to_json, lit
from pyspark.sql.types import StructType, ArrayType, MapType
from transform_utils.countries_config import RENAME_MAPS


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
