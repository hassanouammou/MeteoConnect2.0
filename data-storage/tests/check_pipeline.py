"""Exercise real MinIO and Hudi in an isolated, unique storage-smoke prefix."""
import json
import sys
import uuid
from io import BytesIO
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from common.config import minio_client
from common.spark import BRONZE_SCHEMA, create_spark, hudi_options, prepare_silver
from jobs.silver_to_gold import aggregate_gold


def main():
    run = f"storage-smoke/{uuid.uuid4().hex}"
    client = minio_client()
    rows = [
        {"station_id": "A", "ts": "2004-02-28T01:00:00Z", "temperature": 20, "humidity": 40, "light": 10, "station_name": "mote-A"},
        {"station_id": "A", "timestamp": "2004-02-28T02:00:00Z", "temperature": 24, "humidity": 60},
        {"station_id": "B", "ts": "2004-02-28T01:00:00Z", "temperature": 18, "humidity": 50},
        {"station_id": "B", "ts": "invalid", "temperature": 18, "humidity": 50},
        {"station_id": "B", "ts": "2004-02-28T03:00:00Z", "temperature": 95, "humidity": 50},
        {"station_id": "B", "ts": "2004-02-28T04:00:00Z", "temperature": 18, "humidity": 150},
        {"station_id": " ", "ts": "2004-02-28T05:00:00Z", "temperature": 18, "humidity": 50},
    ]
    spark = None
    try:
        for i, row in enumerate(rows):
            raw = json.dumps(row, indent=2).encode()
            client.put_object("bronze", f"{run}/{i}.json", BytesIO(raw), len(raw), content_type="application/json")
        spark = create_spark("AtmosIQ-Storage-Smoke")
        bronze = (spark.read.schema(BRONZE_SCHEMA).option("multiLine", "true")
                  .option("recursiveFileLookup", "true").json(f"s3a://bronze/{run}/"))
        assert bronze.count() == 7
        silver = prepare_silver(bronze).cache()
        assert silver.count() == 3
        path = f"s3a://silver/{run}/"
        options = hudi_options("smoke_silver", "record_id", "timestamp")
        for _ in range(2):
            silver.write.format("hudi").options(**options).mode("append").save(path)
        snapshot = spark.read.format("hudi").load(path)
        assert snapshot.count() == 3, "Replay duplicated Silver measurements"
        assert snapshot.filter("light = 10 AND station_name = 'mote-A'").count() == 1
        gold_path = f"s3a://gold/{run}/"
        (aggregate_gold(snapshot).write.format("hudi")
         .options(**hudi_options("smoke_gold", "station_id", "updated_at"))
         .mode("append").save(gold_path))
        gold = {r.station_id: r for r in spark.read.format("hudi").load(gold_path).collect()}
        assert len(gold) == 2
        assert gold["A"].avg_temperature == 22.0
        assert gold["A"].avg_humidity == 50.0
        assert gold["A"].total_measures == 2
        assert gold["B"].total_measures == 1
        print("PASS: Bronze 7 -> Silver 3 (replay stable) -> Gold 2 stations")
    finally:
        if spark is not None:
            spark.stop()
        # Delete only this run's fixtures, never the project's data.
        for bucket in ("bronze", "silver", "gold"):
            for obj in client.list_objects(bucket, prefix=run + "/", recursive=True):
                client.remove_object(bucket, obj.object_name)


if __name__ == "__main__":
    main()
