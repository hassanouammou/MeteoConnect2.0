"""Détection des erreurs physiques sur le flux Kafka avec Structured Streaming."""

from __future__ import annotations

import argparse

from pyspark.sql import functions as F

if __package__:
    from .common import (
        WEATHER_JSON_SCHEMA,
        canonicalize_weather,
        configure_minio,
        create_spark_session,
    )
else:
    from common import (
        WEATHER_JSON_SCHEMA,
        canonicalize_weather,
        configure_minio,
        create_spark_session,
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default="localhost:9094")
    parser.add_argument("--topic", default="meteo")
    parser.add_argument("--starting-offsets", choices=("earliest", "latest"), default="latest")
    parser.add_argument("--replay-id", help="Only analyse messages from this real-data replay")
    parser.add_argument("--max-offsets-per-trigger", type=int, default=100000)
    parser.add_argument("--output", default="output/data_processing/streaming_anomalies")
    parser.add_argument(
        "--checkpoint",
        default="checkpoint/data_processing_streaming",
        help="Chemin persistant à conserver entre les redémarrages.",
    )
    parser.add_argument("--min-temperature", type=float, default=-40.0)
    parser.add_argument("--max-temperature", type=float, default=60.0)
    parser.add_argument("--min-humidity", type=float, default=0.0)
    parser.add_argument("--max-humidity", type=float, default=100.0)
    return parser.parse_args()


def main(args: argparse.Namespace | None = None) -> None:
    args = args or parse_args()
    if args.min_temperature > args.max_temperature:
        raise ValueError(
            "--min-temperature doit être inférieur ou égal à --max-temperature."
        )
    if args.min_humidity > args.max_humidity:
        raise ValueError(
            "--min-humidity doit être inférieur ou égal à --max-humidity."
        )
    spark = create_spark_session("AtmosIQ-Kafka-Structured-Streaming")
    try:
        configure_minio(
            spark,
            required=args.output.startswith("s3a://")
            or args.checkpoint.startswith("s3a://"),
        )
        kafka_rows = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", args.bootstrap_servers)
            .option("subscribe", args.topic)
            .option("startingOffsets", args.starting_offsets)
            .option("maxOffsetsPerTrigger", args.max_offsets_per_trigger)
            .load()
        )
        parsed = kafka_rows.select(
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("key").cast("string").alias("kafka_key"),
            F.from_json(
                F.col("value").cast("string"),
                WEATHER_JSON_SCHEMA,
            ).alias("weather"),
        ).select("kafka_topic", "kafka_partition", "kafka_offset", "kafka_key", "weather.*")

        if args.replay_id:
            parsed = parsed.filter(F.col("replay_id") == args.replay_id)
        df = canonicalize_weather(parsed)
        timestamp_text = F.coalesce(
            F.when(F.length(F.trim("timestamp")) > 0, F.trim("timestamp")),
            F.when(F.length(F.trim("ts")) > 0, F.trim("ts")),
        )
        df = (
            df.withColumn("measurement_ts", F.to_timestamp(timestamp_text))
            .withColumn("temperature_value", F.expr("try_cast(temperature AS DOUBLE)"))
            .withColumn("humidity_value", F.expr("try_cast(humidity AS DOUBLE)"))
        )
        has_temperature = F.col("temperature").isNotNull() & (
            F.length(F.trim("temperature")) > 0
        )
        has_humidity = F.col("humidity").isNotNull() & (
            F.length(F.trim("humidity")) > 0
        )
        issue_candidates = F.array(
            F.when(
                F.col("station_id").isNull()
                | (F.length(F.trim("station_id")) == 0),
                F.lit("missing_station_id"),
            ),
            F.when(timestamp_text.isNull(), F.lit("missing_timestamp")),
            F.when(
                timestamp_text.isNotNull() & F.col("measurement_ts").isNull(),
                F.lit("invalid_timestamp"),
            ),
            F.when(~has_temperature, F.lit("missing_temperature")),
            F.when(
                has_temperature & F.col("temperature_value").isNull(),
                F.lit("invalid_temperature_type"),
            ),
            F.when(
                F.col("temperature_value").isNotNull()
                & ~F.col("temperature_value").between(
                    args.min_temperature, args.max_temperature
                ),
                F.lit("temperature_out_of_range"),
            ),
            F.when(~has_humidity, F.lit("missing_humidity")),
            F.when(
                has_humidity & F.col("humidity_value").isNull(),
                F.lit("invalid_humidity_type"),
            ),
            F.when(
                F.col("humidity_value").isNotNull()
                & ~F.col("humidity_value").between(
                    args.min_humidity, args.max_humidity
                ),
                F.lit("humidity_out_of_range"),
            ),
        )
        anomalies = (
            df.withColumn("_issue_candidates", issue_candidates)
            .withColumn(
                "quality_issues",
                F.expr("filter(_issue_candidates, issue -> issue IS NOT NULL)"),
            )
            .filter(F.size("quality_issues") > 0)
            .select(
                "kafka_topic",
                "kafka_partition",
                "kafka_offset",
                "kafka_key",
                "station_id",
                "measurement_ts",
                "temperature",
                "humidity",
                "quality_issues",
            )
        )
        query = (
            anomalies.writeStream.format("json")
            .outputMode("append")
            .option("path", args.output)
            .option("checkpointLocation", args.checkpoint)
            .start()
        )
        print(
            f"Détection active sur Kafka {args.bootstrap_servers}, "
            f"topic {args.topic}; anomalie -> {args.output}"
        )
        query.awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
