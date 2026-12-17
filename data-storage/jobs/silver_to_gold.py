"""Aggregate the complete Silver snapshot by station into Gold Hudi."""
from pathlib import Path
import sys
import os
from pyspark.sql import functions as F
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common.spark import create_spark, hudi_options


def aggregate_gold(silver):
    return (silver.groupBy("station_id").agg(
        F.round(F.avg("temperature"), 2).alias("avg_temperature"),
        F.round(F.avg("humidity"), 2).alias("avg_humidity"),
        F.count("*").alias("total_measures"),
    ).withColumn("updated_at", F.current_timestamp()))


def main():
    spark = create_spark("AtmosIQ-Silver-to-Gold")
    try:
        silver = spark.read.format("hudi").load(os.getenv("SILVER_PATH", "s3a://silver/meteo/"))
        gold = aggregate_gold(silver)
        path = os.getenv("GOLD_HUDI_PATH", "s3a://gold/meteo/")
        (gold.write.format("hudi")
         .options(**hudi_options("meteo_gold", "station_id", "updated_at"))
         .mode("append").save(path))
        spark.read.format("hudi").load(path).select(
            "station_id", "avg_temperature", "avg_humidity", "total_measures"
        ).orderBy("station_id").show(truncate=False)
        print("SUCCESS: Silver -> Hudi Gold")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
