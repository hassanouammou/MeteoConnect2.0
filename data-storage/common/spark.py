"""Spark setup and validated Silver schema owned by Data Storage."""
import os

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StringType, StructField, StructType

FIELDS = (
    "station_id", "station_name", "city", "timestamp", "ts", "ingest_ts",
    "temperature", "humidity", "pressure", "wind_speed", "battery_v",
    "light", "latitude", "longitude",
)
BRONZE_SCHEMA = StructType([StructField(name, StringType(), True) for name in FIELDS])


def create_spark(name):
    spark = (
        SparkSession.builder.appName(name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
        .getOrCreate()
    )
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    endpoint = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    conf.set("fs.s3a.endpoint", endpoint)
    conf.set("fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
    conf.set("fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
    conf.set("fs.s3a.path.style.access", "true")
    conf.set("fs.s3a.connection.ssl.enabled", str(endpoint.startswith("https://")).lower())
    conf.set("fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
    return spark


def prepare_silver(bronze):
    """Accept both producer schemas and retain optional sensor metadata."""
    for field in FIELDS:
        if field not in bronze.columns:
            bronze = bronze.withColumn(field, F.lit(None).cast("string"))
    timestamp = F.coalesce(
        F.when(F.length(F.trim("timestamp")) > 0, F.col("timestamp")),
        F.when(F.length(F.trim("ts")) > 0, F.col("ts")),
    )
    # Keep the existing string column and record keys compatible with older
    # Silver tables. Add a typed UTC instant rather than changing its type.
    df = (bronze.withColumn("timestamp", timestamp)
          .withColumn("measurement_ts", F.to_timestamp("timestamp")))
    df = df.withColumn("station_id", F.trim(F.col("station_id").cast("string")))
    for field in ("temperature", "humidity", "pressure", "wind_speed", "battery_v", "light", "latitude", "longitude"):
        df = df.withColumn(field, F.expr(f"try_cast({field} AS DOUBLE)"))
    df = df.filter(
        (F.length("station_id") > 0)
        & F.col("measurement_ts").isNotNull()
        & F.col("temperature").between(0.0, 45.0)
        & F.col("station_id").isin([str(i) for i in range(1, 55)])
        & F.col("humidity").between(0.0, 100.0)
    )
    return df.select(*[field for field in FIELDS if field != "ts"], "measurement_ts").withColumn(
        "record_id", F.sha2(F.concat_ws("|", "station_id", F.col("timestamp").cast("string")), 256)
    )


def hudi_options(table, key, ordering):
    return {
        "hoodie.table.name": table,
        "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
        "hoodie.datasource.write.operation": "upsert",
        "hoodie.datasource.write.recordkey.field": key,
        "hoodie.datasource.write.precombine.field": ordering,
        "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.NonpartitionedKeyGenerator",
        "hoodie.datasource.write.hive_style_partitioning": "false",
    }
