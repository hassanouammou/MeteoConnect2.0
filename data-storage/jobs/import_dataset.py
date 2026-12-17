"""Archive the complete Intel dataset and prepare batch Bronze JSON files."""

import argparse
import hashlib
import json
import os
import sys
from io import BytesIO
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common.config import minio_client


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", default="/opt/atmosiq/ingestion/mqtt/data/data.txt")
    parser.add_argument("--batch-size", type=int, default=10000)
    args = parser.parse_args()
    if args.batch_size < 1:
        parser.error("batch-size must be positive")
    path = Path(args.input)
    root = Path(__file__).resolve().parents[2]
    sys.path.insert(0, str(root / "ingestion" / "mqtt"))
    from replay import intel_records

    os.environ["INTEL_SORT"] = "false"
    client = minio_client()
    prefix = "datasets/intel-berkeley"
    # Preserve every original line, including those that the parser cannot read.
    client.fput_object("bronze", f"{prefix}/source/data.txt", str(path), content_type="text/plain")
    source_digest = hashlib.sha256()
    source_line_count = 0
    with path.open("rb") as source:
        for line in source:
            source_digest.update(line)
            source_line_count += 1
    source_hash = source_digest.hexdigest()
    # Content-addressed directory avoids mixing imports of different source files.
    bronze_prefix = f"{prefix}/measurements/{source_hash}"
    if args.batch_size != 10000:
        bronze_prefix += f"-batch-{args.batch_size}"
    measurement_count = 0
    batch = []
    stations = set()
    first_timestamp = last_timestamp = None

    def upload_batch(rows, number):
        raw = json.dumps(rows, allow_nan=False, separators=(",", ":")).encode()
        client.put_object("bronze", f"{bronze_prefix}/part-{number:05d}.json",
                          BytesIO(raw), len(raw), content_type="application/json")

    batch_index = 0
    for row in intel_records(str(path), str(path.parent / "mote_locs.txt")):
        batch.append(row)
        measurement_count += 1
        stations.add(row["station_id"])
        first_timestamp = row["ts"] if first_timestamp is None or row["ts"] < first_timestamp else first_timestamp
        last_timestamp = row["ts"] if last_timestamp is None or row["ts"] > last_timestamp else last_timestamp
        if len(batch) == args.batch_size:
            upload_batch(batch, batch_index)
            batch_index += 1
            batch = []
            if batch_index % 20 == 0:
                print(f"Archived {measurement_count:,} measurements", flush=True)
    if batch:
        upload_batch(batch, batch_index)
        batch_index += 1
    expected_files = {
        f"{bronze_prefix}/part-{index:05d}.json" for index in range(batch_index)
    }
    stored_files = {
        item.object_name
        for item in client.list_objects("bronze", prefix=bronze_prefix + "/", recursive=True)
    }
    if stored_files != expected_files:
        raise RuntimeError("Bronze contains missing or unexpected batch files; import manifest was not updated")
    manifest = {
        "dataset": "Intel Berkeley Lab", "source_sha256": source_hash,
        "source_lines": source_line_count, "source_bytes": path.stat().st_size,
        "parsed_measurements": measurement_count, "unreadable_lines": source_line_count - measurement_count,
        "raw_station_ids": len(stations), "first_measurement": first_timestamp,
        "last_measurement": last_timestamp, "bronze_files": batch_index,
        "batch_size": args.batch_size,
        "bronze_path": f"s3a://bronze/{bronze_prefix}/",
        "source_path": f"s3a://bronze/{prefix}/source/data.txt",
    }
    raw = json.dumps(manifest, indent=2).encode()
    client.put_object("bronze", f"{prefix}/manifest.json", BytesIO(raw), len(raw), content_type="application/json")
    print(json.dumps(manifest, indent=2), flush=True)


if __name__ == "__main__":
    main()
