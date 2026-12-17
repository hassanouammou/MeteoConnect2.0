"""Charge les resultats Spark (M3 Gold Hudi + M4 Parquet) dans PostgreSQL pour Grafana.

Lance dans le conteneur atmosiq6.0-spark :
  spark-submit --packages org.postgresql:postgresql:42.7.4 load_postgres.py
"""
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
)

QUALITY_BASE = os.getenv("QUALITY_BASE", "s3a://silver/quality").rstrip("/")
BRONZE_PATH = os.getenv("BRONZE_PATH", "s3a://bronze/meteo/")
GOLD_HUDI_PATH = os.getenv("GOLD_HUDI_PATH", "s3a://gold/meteo/")
PG_URL = os.getenv("PG_URL", "jdbc:postgresql://postgres:5432/meteo")
PG_PROPS = {
    "user": os.getenv("PG_USER", "atmos"),
    "password": os.getenv("PG_PASSWORD", "atmos"),
    "driver": "org.postgresql.Driver",
}

spark = (
    SparkSession.builder.appName("AtmosIQ-Load-Postgres")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    .config(
        "spark.sql.extensions",
        "org.apache.spark.sql.hudi.HoodieSparkSessionExtension",
    )
    .getOrCreate()
)

# Acces MinIO (S3A)
hconf = spark.sparkContext._jsc.hadoopConfiguration()
hconf.set("fs.s3a.endpoint", os.getenv("MINIO_ENDPOINT", "http://minio:9000"))
hconf.set("fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
hconf.set("fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
hconf.set("fs.s3a.path.style.access", "true")
hconf.set("fs.s3a.connection.ssl.enabled", "false")
hconf.set(
    "fs.s3a.aws.credentials.provider",
    "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
)


def write_pg(df, table):
    """Ecrit dans PostgreSQL (truncate + insert : la table et les vues restent)."""
    n = df.count()
    if n == 0:
        raise RuntimeError(f"Refus d'écrire une table vide dans PostgreSQL : {table}")
    (
        df.write.mode("overwrite")
        .option("truncate", "true")
        .jdbc(PG_URL, table, properties=PG_PROPS)
    )
    print(f"[OK] {table} : {n} ligne(s)")


def read_quality(name):
    return spark.read.parquet(f"{QUALITY_BASE}/{name}")


# Les prévisions futures sont obligatoires pour ce parcours de bout en bout.
forecast_status = spark.read.json(f"{QUALITY_BASE}/forecast_status").first()
if forecast_status is None or forecast_status.status != "trained":
    status = forecast_status.status if forecast_status else "absent"
    reason = forecast_status.reason if forecast_status else "aucun statut de prévision"
    raise RuntimeError(f"Prévision indisponible (statut={status}): {reason}")

forecast = read_quality("future_forecasts").select(
    "station_id",
    "target_time",
    F.col("prediction").cast(DoubleType()).alias("prediction"),
    F.lit(None).cast(DoubleType()).alias("label"),
)

# 1) Sorties de M4 (obligatoires)
write_pg(read_quality("hourly_statistics"), "atmos_hourly")
station_stats = read_quality("station_statistics").select(
    "station_id",
    "valid_measurements",
    "avg_temperature",
    "min_temperature",
    "max_temperature",
    "temperature_range",
    "avg_humidity",
    "total_measurements",
    "anomalous_measurements",
    "anomalous_percent",
    "potentially_problematic",
    "ml_anomaly_distance",
    "ml_potentially_problematic",
)
write_pg(station_stats, "atmos_station_stats")
write_pg(read_quality("quality_metrics"), "atmos_quality")

# 2) Evaluation et prévisions futures
write_pg(read_quality("forecast_predictions"), "atmos_forecast_validation")
write_pg(spark.read.json(f"{QUALITY_BASE}/forecast_metrics"), "atmos_forecast_metrics")
write_pg(
    forecast.select(
        "station_id",
        "target_time",
        "prediction",
        "label",
    ),
    "atmos_forecast",
)

# 3) Stations (nom + coordonnees) lues dans le Bronze
bronze_schema = StructType(
    [
        StructField("station_id", StringType()),
        StructField("station_name", StringType()),
        StructField("latitude", DoubleType()),
        StructField("longitude", DoubleType()),
    ]
)
stations = (
    spark.read.schema(bronze_schema)
    .option("recursiveFileLookup", "true")
    .json(BRONZE_PATH)
    .where(F.col("station_id").isNotNull())
    .groupBy("station_id")
    .agg(
        F.first("station_name", ignorenulls=True).alias("station_name"),
        F.first("latitude", ignorenulls=True).alias("latitude"),
        F.first("longitude", ignorenulls=True).alias("longitude"),
    )
)
write_pg(stations, "atmos_stations")

 # 4) Gold de M3 (Hudi)
gold = (
    spark.read.format("hudi")
    .load(GOLD_HUDI_PATH)
    .select(
        "station_id",
        "avg_temperature",
        "avg_humidity",
        "total_measures",
        "updated_at",
    )
)
write_pg(gold, "atmos_gold_summary")

spark.stop()
print("SUCCESS: chargement PostgreSQL termine")