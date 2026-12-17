"""Contrôle qualité, anomalies et statistiques météo batch avec Spark."""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans
from pyspark.sql.types import DoubleType

if __package__:
    from .common import (
        canonicalize_weather,
        configure_minio,
        create_spark_session,
        read_weather,
        resolve_input_path,
    )
else:
    from common import (
        canonicalize_weather,
        configure_minio,
        create_spark_session,
        read_weather,
        resolve_input_path,
    )


def classify_measurements(
    source_df: DataFrame,
    min_temperature: float = -40.0,
    max_temperature: float = 60.0,
    min_humidity: float = 0.0,
    max_humidity: float = 100.0,
    min_pressure: float = 870.0,
    max_pressure: float = 1085.0,
    jump_threshold_c: float = 15.0,
    stuck_count: int = 5,
) -> DataFrame:
    """Ajoute des indicateurs de qualité et d'anomalie sans retirer de lignes."""
    if stuck_count < 2:
        raise ValueError("stuck_count doit être supérieur ou égal à 2.")
    if min_temperature > max_temperature:
        raise ValueError("La température minimale doit être inférieure ou égale au maximum.")
    if min_humidity > max_humidity:
        raise ValueError("L'humidité minimale doit être inférieure ou égale au maximum.")
    if min_pressure > max_pressure:
        raise ValueError("La pression minimale doit être inférieure ou égale au maximum.")
    if jump_threshold_c < 0:
        raise ValueError("jump_threshold_c ne peut pas être négatif.")

    df = canonicalize_weather(source_df)
    timestamp_text = F.coalesce(
        F.when(F.length(F.trim("timestamp")) > 0, F.trim("timestamp")),
        F.when(F.length(F.trim("ts")) > 0, F.trim("ts")),
    )
    df = (
        df.withColumn("_timestamp_text", timestamp_text)
        .withColumn("measurement_ts", F.to_timestamp("_timestamp_text"))
        .withColumn("temperature_value", F.expr("try_cast(temperature AS DOUBLE)"))
        .withColumn("humidity_value", F.expr("try_cast(humidity AS DOUBLE)"))
        .withColumn("pressure_value", F.expr("try_cast(pressure AS DOUBLE)"))
    )

    duplicate_window = Window.partitionBy("station_id", "measurement_ts")
    df = df.withColumn(
        "_same_timestamp_count",
        F.count(F.lit(1)).over(duplicate_window),
    )
    time_window = Window.partitionBy("station_id").orderBy("measurement_ts")
    df = df.withColumn(
        "_temporal_temperature",
        F.when(
            F.col("measurement_ts").isNotNull()
            & (F.col("_same_timestamp_count") == 1),
            F.col("temperature_value"),
        ),
    ).withColumn(
        "_previous_temperature",
        F.lag("_temporal_temperature").over(time_window),
    )

    frozen_conditions = [
        F.col("_temporal_temperature")
        == F.lag("_temporal_temperature", offset).over(time_window)
        for offset in range(1, stuck_count)
    ]
    is_frozen = F.col("_temporal_temperature").isNotNull()
    for condition in frozen_conditions:
        is_frozen = is_frozen & condition

    has_temperature = F.col("temperature").isNotNull() & (F.length(F.trim("temperature")) > 0)
    has_humidity = F.col("humidity").isNotNull() & (F.length(F.trim("humidity")) > 0)
    has_pressure = F.col("pressure").isNotNull() & (F.length(F.trim("pressure")) > 0)
    has_timestamp = F.col("_timestamp_text").isNotNull()

    quality_conditions = [
        (
            F.col("station_id").isNull() | (F.length(F.trim("station_id")) == 0),
            "missing_station_id",
        ),
        (~has_timestamp, "missing_timestamp"),
        (has_timestamp & F.col("measurement_ts").isNull(), "invalid_timestamp"),
        (~has_temperature, "missing_temperature"),
        (has_temperature & F.col("temperature_value").isNull(), "invalid_temperature_type"),
        (
            F.col("temperature_value").isNotNull()
            & ~F.col("temperature_value").between(min_temperature, max_temperature),
            "temperature_out_of_range",
        ),
        (~has_humidity, "missing_humidity"),
        (has_humidity & F.col("humidity_value").isNull(), "invalid_humidity_type"),
        (
            F.col("humidity_value").isNotNull()
            & ~F.col("humidity_value").between(min_humidity, max_humidity),
            "humidity_out_of_range",
        ),
        (has_pressure & F.col("pressure_value").isNull(), "invalid_pressure_type"),
        (
            F.col("pressure_value").isNotNull()
            & ~F.col("pressure_value").between(min_pressure, max_pressure),
            "pressure_out_of_range",
        ),
        (
            F.col("measurement_ts").isNotNull()
            & (F.col("_same_timestamp_count") > 1),
            "duplicate_station_timestamp",
        ),
    ]
    quality_candidates = F.array(
        *[
            F.when(condition, F.lit(issue_code))
            for condition, issue_code in quality_conditions
        ]
    )
    df = df.withColumn("_quality_candidates", quality_candidates).withColumn(
        "quality_issues",
        F.expr("filter(_quality_candidates, issue -> issue IS NOT NULL)"),
    )

    jump_detected = (
        F.col("temperature_value").isNotNull()
        & F.col("_previous_temperature").isNotNull()
        & (
            F.abs(F.col("temperature_value") - F.col("_previous_temperature"))
            > jump_threshold_c
        )
    )
    anomaly_candidates = F.concat(
        F.col("quality_issues"),
        F.array(
            F.when(jump_detected, F.lit("temperature_jump")),
            F.when(is_frozen, F.lit("temperature_stuck")),
        ),
    )
    return (
        df.withColumn("_anomaly_candidates", anomaly_candidates)
        .withColumn(
            "anomaly_types",
            F.expr("filter(_anomaly_candidates, issue -> issue IS NOT NULL)"),
        )
        .withColumn("is_valid", F.size("quality_issues") == 0)
        .withColumn("is_anomaly", F.size("anomaly_types") > 0)
        .drop(
            "_timestamp_text",
            "_same_timestamp_count",
            "_temporal_temperature",
            "_previous_temperature",
            "_quality_candidates",
            "_anomaly_candidates",
        )
    )


def build_quality_metrics(checked_df: DataFrame) -> DataFrame:
    """Calcule les volumes et proportions de mesures valides et anormales."""
    checked_df.createOrReplaceTempView("checked_weather")
    return checked_df.sparkSession.sql(
        """
        SELECT
            station_id,
            COUNT(*) AS total_measurements,
            SUM(CASE WHEN is_valid THEN 1 ELSE 0 END) AS valid_measurements,
            SUM(CASE WHEN NOT is_valid THEN 1 ELSE 0 END) AS invalid_measurements,
            SUM(CASE WHEN is_anomaly THEN 1 ELSE 0 END) AS anomalous_measurements,
            ROUND(100.0 * SUM(CASE WHEN NOT is_valid THEN 1 ELSE 0 END) / COUNT(*), 2)
                AS invalid_percent,
            ROUND(100.0 * SUM(CASE WHEN is_anomaly THEN 1 ELSE 0 END) / COUNT(*), 2)
                AS anomalous_percent
        FROM checked_weather
        GROUP BY station_id
        """
    )


def build_weather_statistics(checked_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Produit les statistiques par heure et le résumé météo par station."""
    checked_df.createOrReplaceTempView("checked_weather")
    valid_rows = checked_df.sparkSession.sql(
        """
        SELECT station_id, measurement_ts, temperature_value, humidity_value
        FROM checked_weather
        WHERE is_valid
        """
    )
    valid_rows.createOrReplaceTempView("valid_weather")
    hourly = checked_df.sparkSession.sql(
        """
        SELECT
            station_id,
            date_trunc('hour', measurement_ts) AS hour,
            COUNT(*) AS measurement_count,
            ROUND(AVG(temperature_value), 2) AS avg_temperature,
            ROUND(MIN(temperature_value), 2) AS min_temperature,
            ROUND(MAX(temperature_value), 2) AS max_temperature,
            ROUND(AVG(humidity_value), 2) AS avg_humidity
        FROM valid_weather
        GROUP BY station_id, date_trunc('hour', measurement_ts)
        """
    )
    hourly_window = Window.partitionBy("station_id").orderBy("hour")
    hourly = hourly.withColumn(
        "change_since_previous_hour_c",
        F.round(
            F.col("avg_temperature")
            - F.lag("avg_temperature").over(hourly_window),
            2,
        ),
    )
    station_statistics = checked_df.sparkSession.sql(
        """
        SELECT
            station_id,
            COUNT(*) AS valid_measurements,
            ROUND(AVG(temperature_value), 2) AS avg_temperature,
            ROUND(MIN(temperature_value), 2) AS min_temperature,
            ROUND(MAX(temperature_value), 2) AS max_temperature,
            ROUND(MAX(temperature_value) - MIN(temperature_value), 2)
                AS temperature_range,
            ROUND(AVG(humidity_value), 2) AS avg_humidity
        FROM valid_weather
        GROUP BY station_id
        """
    )
    quality_by_station = build_quality_metrics(checked_df).select(
        "station_id",
        "total_measurements",
        "anomalous_measurements",
        "anomalous_percent",
    )
    station_statistics = (
        station_statistics.join(quality_by_station, "station_id", "right")
        .fillna(0, subset=["valid_measurements"])
        .withColumn(
            "potentially_problematic",
            (F.col("valid_measurements") > 0)
            & (F.col("total_measurements") >= 5)
            & (F.col("anomalous_percent") >= 20.0),
        )
    )
    return hourly, station_statistics


def detect_sensor_profiles(station_statistics: DataFrame, output_base: str) -> DataFrame:
    """MLlib clusters quality profiles; distance flags require investigation.

    This is unsupervised anomaly detection, not a diagnosis of hardware failure.
    """
    features = station_statistics.select(
        "station_id", "anomalous_percent", "temperature_range",
    ).fillna(0.0)
    vectors = VectorAssembler(inputCols=["anomalous_percent", "temperature_range"], outputCol="features").transform(features)
    if features.select("anomalous_percent", "temperature_range").distinct().count() < 3:
        return station_statistics.withColumn("ml_anomaly_distance", F.lit(0.0)).withColumn("ml_potentially_problematic", F.lit(False))
    scaler = StandardScaler(inputCol="features", outputCol="scaled_features", withMean=True, withStd=True).fit(vectors)
    scaled = scaler.transform(vectors)
    model = KMeans(k=2, seed=42, featuresCol="scaled_features", predictionCol="sensor_cluster").fit(scaled)
    centers = [list(map(float, center)) for center in model.clusterCenters()]
    def distance(vector, cluster):
        return float(sum((float(value) - center) ** 2 for value, center in zip(vector, centers[cluster])) ** 0.5)
    scored = model.transform(scaled).withColumn("ml_anomaly_distance", F.udf(distance, DoubleType())("scaled_features", "sensor_cluster"))
    limits = scored.agg(F.avg("ml_anomaly_distance").alias("mean"), F.stddev_pop("ml_anomaly_distance").alias("std")).first()
    threshold = float(limits['mean'] + 2 * limits['std'])
    scored = scored.select("station_id", "ml_anomaly_distance").withColumn("ml_potentially_problematic", F.col("ml_anomaly_distance") > F.lit(threshold))
    model.write().overwrite().save(output_base.rstrip('/') + '/sensor_model')
    scaler.write().overwrite().save(output_base.rstrip('/') + '/sensor_scaler')
    return station_statistics.join(scored, "station_id", "left")


def _write_parquet(df: DataFrame, output_base: str, table_name: str) -> None:
    base = output_base.rstrip("/\\")
    path = f"{base}/{table_name}"
    df.write.mode("overwrite").parquet(path)
    print(f"Résultats écrits dans : {path}")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", choices=("csv", "json", "bronze", "silver"), default="csv")
    parser.add_argument("--input")
    parser.add_argument("--silver-input", help="Canonical Silver for analytical statistics")
    parser.add_argument("--output-base", default="output/data_processing")
    parser.add_argument("--min-temperature", type=float, default=-40.0)
    parser.add_argument("--max-temperature", type=float, default=60.0)
    parser.add_argument("--min-humidity", type=float, default=0.0)
    parser.add_argument("--max-humidity", type=float, default=100.0)
    parser.add_argument("--min-pressure", type=float, default=870.0)
    parser.add_argument("--max-pressure", type=float, default=1085.0)
    parser.add_argument("--jump-threshold-c", type=float, default=15.0)
    parser.add_argument("--stuck-count", type=int, default=5)
    return parser.parse_args()


def main(args: argparse.Namespace | None = None) -> None:
    args = args or parse_args()
    input_path = resolve_input_path(args.source, args.input)
    use_hudi = args.source == "silver" or bool(getattr(args, "silver_input", None))
    spark = create_spark_session("AtmosIQ-Quality-and-Analysis", use_hudi=use_hudi)
    try:
        uses_minio = (
            args.source in ("bronze", "silver")
            or input_path.startswith("s3a://")
            or args.output_base.startswith("s3a://")
        )
        configure_minio(spark, required=uses_minio)
        source_df = read_weather(spark, args.source, input_path)
        checked_df = classify_measurements(
            source_df,
            min_temperature=args.min_temperature,
            max_temperature=args.max_temperature,
            min_humidity=args.min_humidity,
            max_humidity=args.max_humidity,
            min_pressure=args.min_pressure,
            max_pressure=args.max_pressure,
            jump_threshold_c=args.jump_threshold_c,
            stuck_count=args.stuck_count,
        ).cache()
        quality_metrics = build_quality_metrics(checked_df)
        hourly, station_statistics = build_weather_statistics(checked_df)
        if getattr(args, "silver_input", None):
            silver = read_weather(spark, "silver", args.silver_input)
            canonical = silver.withColumn("temperature_value", F.col("temperature")).withColumn("humidity_value", F.col("humidity")).withColumn("is_valid", F.lit(True)).withColumn("is_anomaly", F.lit(False))
            hourly, valid_stats = build_weather_statistics(canonical)
            station_statistics = valid_stats.drop("total_measurements", "anomalous_measurements", "anomalous_percent", "potentially_problematic").join(quality_metrics.select("station_id", "total_measurements", "anomalous_measurements", "anomalous_percent"), "station_id", "full").fillna(0, subset=["valid_measurements"]).withColumn("potentially_problematic", (F.col("total_measurements") >= 5) & (F.col("anomalous_percent") >= 20))
        station_statistics = detect_sensor_profiles(station_statistics, args.output_base)

        _write_parquet(checked_df, args.output_base, "quality_records")
        _write_parquet(
            checked_df.filter(F.col("is_anomaly")),
            args.output_base,
            "anomalies",
        )
        _write_parquet(quality_metrics, args.output_base, "quality_metrics")
        _write_parquet(hourly, args.output_base, "hourly_statistics")
        _write_parquet(
            station_statistics,
            args.output_base,
            "station_statistics",
        )

        print("--- Indicateurs de qualité par station ---")
        quality_metrics.orderBy("station_id").show(truncate=False)
        print("--- Statistiques météo par station ---")
        station_statistics.orderBy("station_id").show(truncate=False)
        checked_df.unpersist()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
