"""Archive each Kafka payload before acknowledging its offset."""
from pathlib import Path
import sys
import json
import logging
import os
import hashlib
from collections import defaultdict
from io import BytesIO
from urllib.parse import quote
from confluent_kafka import Consumer, KafkaException, TopicPartition
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common.config import minio_client

LOG = logging.getLogger(__name__)


def object_destination(message):
    """Invalid payloads remain traceable outside the valid measurements prefix."""
    try:
        data = json.loads(message.value())
        station = data.get("station_id") if isinstance(data, dict) else None
        if station is None or not str(station).strip():
            raise ValueError("Missing station_id")
        prefix = f"meteo/{quote(str(station).strip(), safe='')}"
        if data.get("replay_id"):
            prefix = f"replays/{quote(str(data['replay_id']), safe='')}/{prefix}"
    except (ValueError, TypeError, UnicodeDecodeError):
        prefix = "rejected/invalid"
    topic = quote(message.topic(), safe="")
    return "bronze", f"{prefix}/{topic}_partition_{message.partition()}_offset_{message.offset()}.json"


def store_message(client, consumer, message):
    bucket, name = object_destination(message)
    payload = message.value()
    payload = payload if payload is not None else b""
    client.put_object(bucket, name, BytesIO(payload), length=len(payload), content_type="application/json")
    consumer.commit(message=message, asynchronous=False)
    return name


def store_batch(client, consumer, messages):
    """Archive compact JSON payloads in lots; acknowledge only after all writes.

    Delivery is at least once. Silver deduplicates station/time keys on replay.
    Invalid or multiline payloads retain the existing per-message archive.
    """
    groups = defaultdict(list)
    for message in messages:
        bucket, name = object_destination(message)
        payload = message.value() or b""
        if name.startswith("rejected/") or b"\n" in payload or b"\r" in payload:
            client.put_object(bucket, name, BytesIO(payload), length=len(payload), content_type="application/json")
            continue
        prefix = name.split("/meteo/", 1)[0] + "/meteo" if name.startswith("replays/") else "meteo"
        groups[(prefix, message.topic(), message.partition())].append(message)
    for (prefix, topic, partition), rows in groups.items():
        first, last = rows[0].offset(), rows[-1].offset()
        raw = b"\n".join(row.value() for row in rows) + b"\n"
        name = f"{prefix}/batches/{topic}_partition_{partition}_offsets_{first}_{last}_count_{len(rows)}.jsonl"
        client.put_object("bronze", name, BytesIO(raw), length=len(raw),
                          content_type="application/x-ndjson",
                          metadata={"sha256": hashlib.sha256(raw).hexdigest()})
    offsets = {}
    for message in messages:
        key = (message.topic(), message.partition())
        offsets[key] = max(offsets.get(key, -1), message.offset())
    consumer.commit(offsets=[TopicPartition(t, p, o + 1) for (t, p), o in offsets.items()], asynchronous=False)
    return len(messages)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    client = minio_client()
    if not client.bucket_exists("bronze"):
        raise RuntimeError("Run jobs/create_buckets.py before starting the consumer")
    consumer = Consumer({
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094"),
        "group.id": os.getenv("KAFKA_GROUP_ID", "atmosiq-storage-v1"),
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
    })
    count = 0
    batch_size = int(os.getenv("BRONZE_BATCH_SIZE", "1000"))
    if batch_size < 1:
        raise ValueError("BRONZE_BATCH_SIZE must be positive")
    try:
        consumer.subscribe([os.getenv("KAFKA_TOPIC", "meteo")])
        while True:
            messages = consumer.consume(num_messages=batch_size, timeout=1.0)
            if not messages:
                continue
            for message in messages:
                if message.error():
                    raise KafkaException(message.error())
            count += store_batch(client, consumer, messages)
            LOG.info("Archived %s messages", count)
    except KeyboardInterrupt:
        LOG.info("Consumer stopped")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
