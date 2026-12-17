"""Prévision de la prochaine température observée avec Spark MLlib."""

from __future__ import annotations

import argparse
import math
import os

from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType
from pyspark.sql.window import Window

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


MINIMUM_EXAMPLES = 10
FEATURE_COLUMNS = (
    "temperature_value",
    "humidity_value",
    "hour_sin",
    "hour_cos",
    "station_vector",
)


def prepare_forecast_rows(source_df: DataFrame, horizon_steps: int = 1, include_unlabeled: bool = False) -> DataFrame:
    """Crée un label futur par station; les features viennent du temps courant."""
    if horizon_steps < 1:
        raise ValueError("horizon_steps doit être supérieur ou égal à 1.")

    df = canonicalize_weather(source_df)
    timestamp_text = F.coalesce(
        F.when(F.length(F.trim("timestamp")) > 0, F.trim("timestamp")),
        F.when(F.length(F.trim("ts")) > 0, F.trim("ts")),
    )
    df = (
        df.withColumn("measurement_ts", F.to_timestamp(timestamp_text))
        .withColumn("temperature_value", F.expr("try_cast(temperature AS DOUBLE)"))
        .withColumn("humidity_value", F.expr("try_cast(humidity AS DOUBLE)"))
        .filter(
            F.col("station_id").isNotNull()
            & F.col("measurement_ts").isNotNull()
            & F.col("temperature_value").between(-40.0, 60.0)
            & F.col("humidity_value").between(0.0, 100.0)
        )
    )

    station_window = Window.partitionBy("station_id").orderBy("measurement_ts")
    df = (
        df.withColumn(
            "label",
            F.lead("temperature_value", horizon_steps).over(station_window),
        )
        .withColumn(
            "target_time",
            F.lead("measurement_ts", horizon_steps).over(station_window),
        )
        .withColumn(
            "hour_decimal",
            F.hour("measurement_ts") + F.minute("measurement_ts") / F.lit(60.0),
        )
        .withColumn(
            "hour_sin",
            F.sin(F.lit(2.0 * math.pi) * F.col("hour_decimal") / F.lit(24.0)),
        )
        .withColumn(
            "hour_cos",
            F.cos(F.lit(2.0 * math.pi) * F.col("hour_decimal") / F.lit(24.0)),
        )
    )
    if os.getenv("ATMOS_FIXED_HOUR") == "1":
        df = df.withColumn("label", F.when(F.unix_timestamp("target_time") - F.unix_timestamp("measurement_ts") == 3600 * horizon_steps, F.col("label")))
    if not include_unlabeled:
        df = df.filter(F.col("label").isNotNull() & F.col("target_time").isNotNull())
    return df.select(
        "station_id",
        "measurement_ts",
        "target_time",
        "temperature_value",
        "humidity_value",
        "hour_sin",
        "hour_cos",
        "label",
    )


def _path(base: str, child: str) -> str:
    normalized_base = base.rstrip("/\\")
    return f"{normalized_base}/{child}"


def _write_status(
    spark: SparkSession,
    output_base: str,
    status: str,
    source: str,
    examples: int,
    training_examples: int,
    test_examples: int,
    horizon_steps: int,
    reason: str,
) -> None:
    schema = StructType(
        [
            StructField("status", StringType(), False),
            StructField("source", StringType(), False),
            StructField("forecast_examples", DoubleType(), False),
            StructField("training_examples", DoubleType(), False),
            StructField("test_examples", DoubleType(), False),
            StructField("horizon_steps", DoubleType(), False),
            StructField("horizon_description", StringType(), False),
            StructField("reason", StringType(), False),
        ]
    )
    row = (
        status,
        source,
        float(examples),
        float(training_examples),
        float(test_examples),
        float(horizon_steps),
        f"Prochaine mesure disponible, {horizon_steps} observation(s) plus tard",
        reason,
    )
    spark.createDataFrame([row], schema).write.mode("overwrite").json(
        _path(output_base, "forecast_status")
    )


def _chronological_split(
    examples: DataFrame,
) -> tuple[DataFrame, DataFrame, int]:
    """Sépare l'entraînement et le test selon l'instant de la cible."""
    timed_examples = examples.withColumn(
        "_target_epoch",
        F.unix_timestamp("target_time").cast("double"),
    )
    quantiles = timed_examples.approxQuantile("_target_epoch", [0.8], 0.001)
    if not quantiles:
        return timed_examples.limit(0), timed_examples.limit(0), 0

    cutoff = quantiles[0]
    training = timed_examples.filter(F.col("_target_epoch") <= cutoff)
    testing = timed_examples.filter(F.col("_target_epoch") > cutoff)
    return training, testing, training.count()


def _metrics_row(
    evaluator: RegressionEvaluator,
    predictions: DataFrame,
    test_variance: float,
) -> dict[str, float | None]:
    model_metrics = {
        "mae": evaluator.setMetricName("mae").evaluate(predictions),
        "rmse": evaluator.setMetricName("rmse").evaluate(predictions),
    }
    if test_variance > 0.0:
        model_metrics["r2"] = evaluator.setMetricName("r2").evaluate(predictions)
    else:
        model_metrics["r2"] = None

    baseline_evaluator = RegressionEvaluator(
        labelCol="label",
        predictionCol="baseline_prediction",
    )
    model_metrics["baseline_mae"] = baseline_evaluator.setMetricName("mae").evaluate(
        predictions
    )
    model_metrics["baseline_rmse"] = baseline_evaluator.setMetricName(
        "rmse"
    ).evaluate(predictions)
    return model_metrics


def train_forecast(
    spark: SparkSession,
    source_df: DataFrame,
    source_name: str,
    output_base: str,
    model_path: str,
    horizon_steps: int = 1,
    minimum_examples: int = MINIMUM_EXAMPLES,
) -> None:
    """Entraîne, évalue et enregistre le modèle si l'historique est suffisant."""
    if minimum_examples < 3:
        raise ValueError("minimum_examples doit être supérieur ou égal à 3.")

    if os.getenv("ATMOS_FIXED_HOUR") == "1":
        source_df = (source_df.withColumn("bucket", F.date_trunc("hour", F.col("measurement_ts")))
                     .groupBy("station_id", "bucket").agg(F.avg("temperature").alias("temperature"), F.avg("humidity").alias("humidity"))
                     .withColumn("timestamp", F.col("bucket").cast("string")))
    examples = prepare_forecast_rows(
        source_df, horizon_steps=horizon_steps
    ).cache()
    example_count = examples.count()
    if example_count < minimum_examples:
        reason = (
            f"Historique insuffisant : {example_count} paire(s) cible/features, "
            f"minimum requis {minimum_examples}. Aucun modèle n'a été entraîné."
        )
        print(reason)
        _write_status(
            spark,
            output_base,
            "insufficient_history",
            source_name,
            example_count,
            0,
            0,
            horizon_steps,
            reason,
        )
        examples.unpersist()
        return

    training, testing, training_count = _chronological_split(examples)
    test_count = testing.count()
    if training_count < 2 or test_count < 2:
        reason = (
            "Le découpage chronologique ne fournit pas assez d'exemples "
            "pour entraîner et évaluer le modèle."
        )
        print(reason)
        _write_status(
            spark,
            output_base,
            "insufficient_history",
            source_name,
            example_count,
            training_count,
            test_count,
            horizon_steps,
            reason,
        )
        examples.unpersist()
        return

    indexer = StringIndexer(
        inputCol="station_id",
        outputCol="station_index",
        handleInvalid="keep",
    )
    encoder = OneHotEncoder(
        inputCols=["station_index"],
        outputCols=["station_vector"],
        handleInvalid="keep",
    )
    assembler = VectorAssembler(
        inputCols=list(FEATURE_COLUMNS),
        outputCol="features",
        handleInvalid="error",
    )
    regression = LinearRegression(
        featuresCol="features",
        labelCol="label",
        predictionCol="prediction",
        maxIter=100,
    )
    pipeline = Pipeline(stages=[indexer, encoder, assembler, regression])
    model = pipeline.fit(training)

    predictions = model.transform(testing).withColumn(
        "baseline_prediction",
        F.col("temperature_value"),
    ).cache()
    test_variance = (
        testing.agg(F.variance("label").alias("target_variance")).first()[
            "target_variance"
        ]
        or 0.0
    )
    evaluator = RegressionEvaluator(labelCol="label", predictionCol="prediction")
    metrics = _metrics_row(evaluator, predictions, test_variance)
    metric_schema = StructType(
        [
            StructField("metric", StringType(), False),
            StructField("value", DoubleType(), True),
        ]
    )
    metrics_df = spark.createDataFrame(
        [(name, value) for name, value in metrics.items()],
        metric_schema,
    )
    metrics_df.write.mode("overwrite").json(_path(output_base, "forecast_metrics"))
    predictions.select(
        "station_id",
        "measurement_ts",
        "target_time",
        "label",
        "prediction",
        "baseline_prediction",
    ).write.mode("overwrite").parquet(_path(output_base, "forecast_predictions"))

    # Evaluation remains out of time. A separate final fit uses the complete
    # observed history to forecast beyond the last real measurement per station.
    final_model = pipeline.fit(examples)
    cadence = examples.withColumn(
        "step_seconds",
        (F.unix_timestamp("target_time") - F.unix_timestamp("measurement_ts")) / F.lit(horizon_steps),
    ).filter("step_seconds > 0").groupBy("station_id").agg(
        F.expr("percentile_approx(step_seconds, 0.5)").alias("step_seconds")
    )
    latest_window = Window.partitionBy("station_id").orderBy(F.col("measurement_ts").desc())
    latest = (prepare_forecast_rows(source_df, horizon_steps, include_unlabeled=True)
              .withColumn("_rank", F.row_number().over(latest_window))
              .filter("_rank = 1").drop("_rank")
              .join(cadence, "station_id", "inner")
              .withColumn("target_time", F.from_unixtime(
                  F.unix_timestamp("measurement_ts") + F.col("step_seconds") * F.lit(horizon_steps)
              ).cast("timestamp")))
    future = final_model.transform(latest).select(
        "station_id", "measurement_ts", "target_time", "prediction", "step_seconds",
    )
    future.write.mode("overwrite").parquet(_path(output_base, "future_forecasts"))
    final_model.write().overwrite().save(model_path)
    _write_status(
        spark,
        output_base,
        "trained",
        source_name,
        example_count,
        training_count,
        test_count,
        horizon_steps,
        "Modèle évalué sur les mesures les plus récentes, après séparation chronologique.",
    )
    print("--- Métriques du modèle et de la référence dernière valeur ---")
    for metric_name, value in metrics.items():
        print(f"{metric_name}: {value}")
    print(f"Modèle enregistré dans : {model_path}")
    predictions.unpersist()
    examples.unpersist()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", choices=("csv", "json", "bronze", "silver"), default="csv")
    parser.add_argument("--input")
    parser.add_argument("--output-base", default="output/data_processing")
    parser.add_argument("--model-path", default="output/data_processing/temperature_model")
    parser.add_argument("--horizon-steps", type=int, default=1)
    parser.add_argument("--minimum-examples", type=int, default=MINIMUM_EXAMPLES)
    return parser.parse_args()


def main(args: argparse.Namespace | None = None) -> None:
    args = args or parse_args()
    if args.horizon_steps < 1:
        raise ValueError("--horizon-steps doit être supérieur ou égal à 1.")
    if args.minimum_examples < 3:
        raise ValueError("--minimum-examples doit être supérieur ou égal à 3.")

    input_path = resolve_input_path(args.source, args.input)
    use_hudi = args.source == "silver"
    spark = create_spark_session("AtmosIQ-Temperature-Forecast", use_hudi=use_hudi)
    try:
        uses_minio = (
            args.source in ("bronze", "silver")
            or input_path.startswith("s3a://")
            or args.output_base.startswith("s3a://")
            or args.model_path.startswith("s3a://")
        )
        configure_minio(spark, required=uses_minio)
        source_df = read_weather(spark, args.source, input_path)
        train_forecast(
            spark,
            source_df,
            args.source,
            args.output_base,
            args.model_path,
            horizon_steps=args.horizon_steps,
            minimum_examples=args.minimum_examples,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
