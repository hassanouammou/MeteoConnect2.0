"""Replay real Intel records through MQTT and verify their Kafka/Bronze arrival."""
import argparse
import hashlib
import json
import os
import re
import sys
import threading
import time
from datetime import datetime, timezone
from collections import Counter
from pathlib import Path

import paho.mqtt.client as mqtt
from confluent_kafka import Consumer, TopicPartition

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "data-storage"))
sys.path.insert(0, str(ROOT / "ingestion/mqtt"))
from common.config import minio_client
from replay import intel_records


def checksum(payload):
    return int.from_bytes(hashlib.sha256(payload).digest(), "big")


def archived_count(objects):
    return sum(int(match.group(1)) if (match := re.search(r"_count_(\d+)\.jsonl$", item.object_name)) else 1
               for item in objects)


def verify_objects(client, objects, expected_count, expected_checksum, run_id):
    total, offsets, count = 0, {}, 0
    for item in objects:
        response = client.get_object("bronze", item.object_name)
        try:
            payload = response.read()
        finally:
            response.close()
            response.release_conn()
        payloads = payload.splitlines() if item.object_name.endswith(".jsonl") else [payload]
        for record in payloads:
            row = json.loads(record)
            if row.get("replay_id") != run_id:
                raise RuntimeError("Unexpected replay ID in Bronze")
            total = (total + checksum(record)) % (1 << 256)
            count += 1
        match = re.search(r"_partition_(\d+)_offset_(\d+)\.json$", item.object_name)
        if not match:
            match = re.search(r"_partition_(\d+)_offsets_\d+_(\d+)_count_\d+\.jsonl$", item.object_name)
        if not match:
            raise RuntimeError("Missing Kafka partition/offset in Bronze object name")
        partition, offset = map(int, match.groups())
        offsets[partition] = max(offsets.get(partition, -1), offset)
    if count != expected_count or total != expected_checksum:
        raise RuntimeError("Published payloads do not match Bronze (missing, changed or duplicated messages)")
    return offsets


def balanced_records(records, station_ids, limit):
    ids = sorted(station_ids, key=int)
    quotas = {sid: limit // len(ids) + (i < limit % len(ids)) for i, sid in enumerate(ids)}
    counts = Counter()
    emitted = 0
    for row in records:
        sid = row['station_id']
        if counts[sid] < quotas.get(sid, 0):
            counts[sid] += 1
            emitted += 1
            yield row
            if emitted == limit:
                return


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--max-rows", type=int, default=0, help="0 = complete dataset")
    parser.add_argument("--rate", type=float, default=100)
    parser.add_argument("--timeout", type=int, default=7200)
    parser.add_argument("--input", default=str(ROOT / "ingestion/mqtt/data/data.txt.gz"))
    args = parser.parse_args()
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,80}", args.run_id):
        parser.error("run-id must contain 1-80 letters, digits, hyphens or underscores")
    if args.max_rows < 0 or args.rate < 0 or args.timeout < 1:
        parser.error("max-rows and rate must be nonnegative; timeout must be positive")
    source = Path(args.input)
    if not source.is_file():
        raise FileNotFoundError("Real dataset missing; run storage.ps1 prepare first")
    store = minio_client()
    prefix = f"replays/{args.run_id}"
    if next(store.list_objects("bronze", prefix=prefix + "/", recursive=True), None):
        raise RuntimeError("Replay ID already exists; choose a new ID to keep results isolated")
    os.environ["INTEL_SORT"] = "true"
    connected = threading.Event()
    sender = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                         client_id="intel-" + args.run_id[:50])
    sender.max_inflight_messages_set(1000)
    sender.max_queued_messages_set(10000)

    def on_connect(client, userdata, flags, reason_code, properties):
        if not reason_code.is_failure:
            connected.set()

    sender.on_connect = on_connect
    sender.connect(os.getenv("MQTT_HOST", "mosquitto"), 1883)
    sender.loop_start()
    count, expected_checksum, pending = 0, 0, []
    try:
        if not connected.wait(30):
            raise TimeoutError("MQTT connection did not become ready")
        records = intel_records(str(source), str(source.parent / "mote_locs.txt"))
        if args.max_rows:
            station_ids = {line.split()[0] for line in (source.parent / "mote_locs.txt").read_text().splitlines() if line.strip()}
            from itertools import islice
            records = islice((row for row in records if row["station_id"] in station_ids), args.max_rows)
        started = time.monotonic()
        for count, row in enumerate(records, 1):
            row.update(replay_id=args.run_id, replay_sequence=count,
                       ingest_ts=datetime.now(timezone.utc).isoformat())
            payload = json.dumps(row, allow_nan=False, separators=(",", ":")).encode()
            pending.append(sender.publish(f"meteo/stations/{row['station_id']}", payload, qos=1))
            expected_checksum = (expected_checksum + checksum(payload)) % (1 << 256)
            if pending[-1].rc != mqtt.MQTT_ERR_SUCCESS:
                raise RuntimeError("MQTT publish queue rejected a measurement")
            if len(pending) >= 1000:
                for receipt in pending:
                    receipt.wait_for_publish(timeout=30)
                    if not receipt.is_published():
                        raise TimeoutError("MQTT publication was not acknowledged")
                pending.clear()
                if count % 1000 == 0:
                    print(f"Published {count} real measurements", flush=True)
            if args.rate > 0:
                delay = started + count / args.rate - time.monotonic()
                if delay > 0:
                    time.sleep(delay)
        for receipt in pending:
            receipt.wait_for_publish(timeout=30)
            if not receipt.is_published():
                raise TimeoutError("MQTT publication was not acknowledged")
    finally:
        sender.disconnect()
        sender.loop_stop()
    if not count:
        raise RuntimeError("No interpretable source measurements")
    deadline = time.monotonic() + args.timeout
    while True:
        objects = list(store.list_objects("bronze", prefix=prefix + "/meteo/", recursive=True))
        received = archived_count(objects)
        print(f"Bronze received {received}/{count}", flush=True)
        if received >= count:
            break
        if time.monotonic() >= deadline:
            raise TimeoutError("Not all published messages arrived in Bronze")
        time.sleep(2)
    offsets = verify_objects(store, objects, count, expected_checksum, args.run_id)
    topic = os.getenv("KAFKA_TOPIC", "meteo")
    observer = Consumer({
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        "group.id": os.getenv("KAFKA_GROUP_ID", "atmosiq-storage-v1"),
        "enable.auto.commit": False,
    })
    try:
        while True:
            positions = observer.committed([TopicPartition(topic, p) for p in offsets], timeout=10)
            if all(p.offset >= offsets[p.partition] + 1 for p in positions):
                break
            if time.monotonic() >= deadline:
                raise TimeoutError("Storage consumer offsets were not committed")
            time.sleep(1)
    finally:
        observer.close()
    manifest = {
        "dataset": "Intel Berkeley Lab", "replay_id": args.run_id,
        "source_file": str(source), "requested_max_rows": args.max_rows,
        "parsed_measurements": count, "bronze_files": len(objects),
        "bronze_path": f"s3a://bronze/{prefix}/meteo/",
        "transport": "Intel dataset -> MQTT -> Kafka meteo -> MinIO Bronze",
        "payloads_verified": True, "kafka_offsets_verified": True,
        "kafka_last_offsets": {str(p): o for p, o in offsets.items()},
        "payload_checksum_sum_sha256": f"{expected_checksum:064x}",
        "published_at": datetime.now(timezone.utc).isoformat(),
    }
    from io import BytesIO
    raw = json.dumps(manifest, indent=2).encode()
    store.put_object("bronze", prefix + "/manifest.json", BytesIO(raw), len(raw),
                     content_type="application/json")
    print(json.dumps(manifest, indent=2), flush=True)
    print("PASS: real dataset -> MQTT -> Kafka -> Bronze; payloads and offsets verified", flush=True)


if __name__ == "__main__":
    main()
