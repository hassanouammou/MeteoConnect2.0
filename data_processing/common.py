"""Configuration et lecture partagées par les jobs Spark AtmosIQ."""

from __future__ import annotations

import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
)


CSV_SCHEMA = StructType(
    [
        StructField("station_id", StringType(), True),
        StructField("timestamp", StringType(), True),
        StructField("temperature", StringType(), True),
        StructField("humidity", StringType(), True),
        StructField("pressure", StringType(), True),
    ]
)

WEATHER_JSON_SCHEMA = StructType(
    [
        StructField("station_id", StringType(), True),
        StructField("station_name", StringType(), True),
        StructField("replay_id", StringType(), True),
        StructField("latitude", DoubleType(), True),
        StructField("longitude", DoubleType(), True),
        StructField("timestamp", StringType(), True),
        StructField("ts", StringType(), True),
        StructField("temperature", StringType(), True),
        StructField("humidity", StringType(), True),
        StructField("pressure", StringType(), True),
        StructField("wind_speed", StringType(), True),
        StructField("battery_v", StringType(), True),
        StructField("ingest_ts", StringType(), True),
    ]
)

WEATHER_COLUMNS = (
    "station_id",
    "station_name",
    "timestamp",
    "ts",
    "temperature",
    "humidity",
    "pressure",
)


def create_spark_session(app_name: str, use_hudi: bool = False) -> SparkSession:
    """Crée une SparkSession et active l'extension Hudi uniquement si nécessaire."""
    builder = SparkSession.builder.appName(app_name).config(
        "spark.sql.session.timeZone", "UTC"
    )
    if use_hudi:
        builder = (
            builder.config(
                "spark.serializer",
                "org.apache.spark.serializer.KryoSerializer",
            )
            .config(
                "spark.sql.extensions",
                "org.apache.spark.sql.hudi.HoodieSparkSessionExtension",
            )
        )
    return builder.getOrCreate()


def configure_minio(spark: SparkSession, required: bool) -> None:
    """Configure l'accès S3A à MinIO sans intégrer d'identifiants au code."""
    if not required:
        return

    access_key = os.environ.get("MINIO_ROOT_USER")
    secret_key = os.environ.get("MINIO_ROOT_PASSWORD")
    if not access_key or not secret_key:
        raise RuntimeError(
            "Les variables MINIO_ROOT_USER et MINIO_ROOT_PASSWORD sont "
            "nécessaires pour lire ou écrire dans MinIO."
        )

    hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
    hadoop_conf.set(
        "fs.s3a.endpoint",
        os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
    )
    hadoop_conf.set("fs.s3a.access.key", access_key)
    hadoop_conf.set("fs.s3a.secret.key", secret_key)
    hadoop_conf.set("fs.s3a.path.style.access", "true")
    hadoop_conf.set("fs.s3a.connection.ssl.enabled", "false")
    hadoop_conf.set(
        "fs.s3a.aws.credentials.provider",
        "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
    )


def canonicalize_weather(df: DataFrame) -> DataFrame:
    """Uniformise les champs utiles et accepte les deux noms d'horodatage."""
    for column in WEATHER_COLUMNS:
        if column not in df.columns:
            df = df.withColumn(column, F.lit(None).cast("string"))
        else:
            df = df.withColumn(column, df[column].cast("string"))
    return df


def read_weather(spark: SparkSession, source: str, path: str) -> DataFrame:
    """Lit un CSV de test, des JSON Bronze ou la table Hudi Silver."""
    if source == "csv":
        return spark.read.option("header", "true").schema(CSV_SCHEMA).csv(path)
    if source in ("json", "bronze"):
        return (
            spark.read.schema(WEATHER_JSON_SCHEMA)
            .option("recursiveFileLookup", "true")
            .json(path)
        )
    if source == "silver":
        return spark.read.format("hudi").load(path)
    raise ValueError(f"Source inconnue : {source}")


def resolve_input_path(source: str, path: str | None) -> str:
    """Choisit un chemin adapté à la source ou exige un chemin explicite."""
    if path:
        return path
    defaults = {
        "csv": "data_processing/sample_weather.csv",
        "bronze": "s3a://bronze/meteo/",
        "silver": "s3a://silver/meteo/",
    }
    if source not in defaults:
        raise ValueError(f"La source {source} exige l'option --input.")
    return defaults[source]
