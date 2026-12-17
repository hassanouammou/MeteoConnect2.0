"""Process all archived Intel measurements and export readable results."""

import sys
import argparse
import json
import re
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.storagelevel import StorageLevel

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from jobs.silver_to_gold import aggregate_gold
from common.spark import BRONZE_SCHEMA, create_spark, hudi_options, prepare_silver
from common.config import minio_client


def station_reference_summary(rows):
    reference = Path(__file__).resolve().parents[2] / "ingestion/mqtt/data/mote_locs.txt"
    known = {line.split()[0] for line in reference.read_text().splitlines() if line.strip()}
    unknown = sorted({str(row["station_id"]) for row in rows} - known, key=int)
    return {
        "location_reference_station_ids": len(known),
        "gold_ids_without_location_reference": unknown,
        "gold_measurements_without_location_reference": sum(
            int(row["total_measures"]) for row in rows if str(row["station_id"]) not in known
        ),
        "station_validation": "Non-empty station ID; identifiers absent from mote_locs.txt are retained and reported, not silently discarded",
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", default="/tmp/atmosiq-intel-results")
    parser.add_argument("--replay-id", help="Process a verified MQTT/Kafka replay instead of the direct import")
    args = parser.parse_args()
    if args.replay_id and not re.fullmatch(r"[a-zA-Z0-9_-]{1,80}", args.replay_id):
        parser.error("Invalid replay-id")
    output = Path(args.output_dir)
    output.mkdir(parents=True, exist_ok=True)
    client = minio_client()
    prefix = f"replays/{args.replay_id}" if args.replay_id else "datasets/intel-berkeley"
    response = client.get_object("bronze", prefix + "/manifest.json")
    try:
        report = json.loads(response.read())
    finally:
        response.close()
        response.release_conn()
    if args.replay_id and not (report.get("payloads_verified") and report.get("kafka_offsets_verified")):
        raise RuntimeError("MQTT/Kafka replay has not passed transport verification")
    spark = create_spark("AtmosIQ-Complete-Intel-Dataset")
    spark.sparkContext.setLogLevel("WARN")
    silver_path = f"s3a://silver/{prefix}/meteo/"
    gold_path = f"s3a://gold/{prefix}/meteo/"
    try:
        bronze = (spark.read.schema(BRONZE_SCHEMA).option("multiLine", "false")
                  .option("recursiveFileLookup", "true").json(report["bronze_path"])
                  .persist(StorageLevel.DISK_ONLY))
        bronze_count = bronze.count()
        if bronze_count != report["parsed_measurements"]:
            raise RuntimeError(f"Incomplete Bronze: {bronze_count} != {report['parsed_measurements']}")
        silver = prepare_silver(bronze).persist(StorageLevel.DISK_ONLY)
        valid_count = silver.count()
        unique_count = silver.select("record_id").distinct().count()
        print(f"BRONZE={bronze_count} VALID={valid_count} UNIQUE={unique_count}", flush=True)
        # Identical station/time keys can have conflicting values. Select one
        # deterministically so batch replays produce the same Silver snapshot.
        from pyspark.sql.window import Window
        value_columns = sorted(c for c in silver.columns if c != "record_id")
        ordering = F.to_json(F.struct(*[F.col(c) for c in value_columns]), options={"ignoreNullFields": "false"})
        silver_unique = (silver.withColumn("_rank", F.row_number().over(
            Window.partitionBy("record_id").orderBy(ordering)))
            .filter("_rank = 1").drop("_rank"))
        options = hudi_options("intel_meteo_silver", "record_id", "timestamp")
        options.update({"hoodie.upsert.shuffle.parallelism": "4", "hoodie.insert.shuffle.parallelism": "4"})
        silver_unique.write.format("hudi").options(**options).mode("append").save(silver_path)
        stored = spark.read.format("hudi").load(silver_path)
        stored_count = stored.count()
        if stored_count != unique_count:
            raise RuntimeError(f"Silver verification failed: {stored_count} != {unique_count}")
        gold = aggregate_gold(stored)
        (gold.write.format("hudi")
         .options(**hudi_options("intel_meteo_gold", "station_id", "updated_at"))
         .mode("append").save(gold_path))
        # Read back the stored Hudi result, rather than exporting an in-memory calculation.
        result = spark.read.format("hudi").load(gold_path)
        rows = result.select("station_id", "avg_temperature", "avg_humidity", "total_measures").orderBy(F.col("station_id").cast("int")).collect()
        if sum(r.total_measures for r in rows) != stored_count:
            raise RuntimeError("Gold counts do not match Silver")
        import csv
        with (output / "station_statistics.csv").open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=rows[0].asDict().keys())
            writer.writeheader()
            writer.writerows(r.asDict() for r in rows)
        report.update({
            "executed_at": datetime.now(timezone.utc).isoformat(),
            "bronze_read_measurements": bronze_count,
            "valid_before_deduplication": valid_count,
            "rejected_by_silver": bronze_count - valid_count,
            "duplicate_station_timestamp_rows": valid_count - unique_count,
            "silver_stored_measurements": stored_count, "gold_stations": len(rows),
            "silver_path": silver_path, "gold_path": gold_path,
            "gold_total_measures": sum(r.total_measures for r in rows),
            "deduplication": "One row per station and timestamp text; lexicographically first complete normalized row on conflicts",
            "execution": ("Dataset replay through MQTT/Kafka, followed by batch Silver/Gold processing"
                          if args.replay_id else "Complete batch import of the local dataset into Storage; MQTT/Kafka are not used by this batch command"),
        })
        report.update(station_reference_summary([r.asDict() for r in rows]))
        (output / "processing_report.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
        for name in ("station_statistics.csv", "processing_report.json"):
            client.fput_object("gold", f"{prefix}/reports/{name}", str(output / name))
        print(json.dumps(report, indent=2), flush=True)
        result.select("station_id", "avg_temperature", "avg_humidity", "total_measures").orderBy(F.col("station_id").cast("int")).show(70, truncate=False)
        print("SUCCESS: " + ("KAFKA REPLAY" if args.replay_id else "COMPLETE INTEL DATASET") + " STORED AND VERIFIED", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
