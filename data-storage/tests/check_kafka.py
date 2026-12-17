"""Kafka -> Bronze integration against a dedicated disposable broker."""
import os
import sys
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic
from jobs.kafka_to_bronze import store_message
from common.config import minio_client


def main():
    bootstrap = os.getenv("KAFKA_SMOKE_BOOTSTRAP", "atmosiq-storage-smoke-kafka:9092")
    topic = "storage-smoke-" + uuid.uuid4().hex
    admin = AdminClient({"bootstrap.servers": bootstrap})
    admin.create_topics([NewTopic(topic, 1, 1)])[topic].result(timeout=30)
    client = minio_client()
    consumer = Consumer({
        "bootstrap.servers": bootstrap, "group.id": topic,
        "auto.offset.reset": "earliest", "enable.auto.commit": False,
        "enable.auto.offset.store": False,
    })
    stored = []
    try:
        producer = Producer({"bootstrap.servers": bootstrap})
        payloads = [b'{ "station_id": "__' + topic.encode() + b'", "ts": "2004-02-28T01:00:00Z", "temperature": 20, "humidity": 50 }', b"invalid JSON"]
        errors = []
        def delivered(error, msg):
            if error:
                errors.append(error)
        for payload in payloads:
            producer.produce(topic, payload, partition=0, on_delivery=delivered)
        assert producer.flush(30) == 0 and not errors
        consumer.subscribe([topic])
        deadline = time.monotonic() + 45
        while len(stored) < len(payloads) and time.monotonic() < deadline:
            msg = consumer.poll(1)
            if msg is None:
                continue
            if msg.error():
                raise RuntimeError(msg.error())
            name = store_message(client, consumer, msg)
            stored.append(name)
            response = client.get_object("bronze", name)
            try:
                assert response.read() == payloads[len(stored) - 1]
            finally:
                response.close()
                response.release_conn()
        assert len(stored) == 2, "Messages did not arrive before timeout"
        positions = consumer.committed(consumer.assignment(), timeout=10)
        assert positions[0].offset == 2
        assert stored[1].startswith("rejected/invalid/")
        print("PASS: real Kafka -> Bronze, original payloads and committed offset verified")
    finally:
        consumer.close()
        for name in stored:
            client.remove_object("bronze", name)
        admin.delete_topics([topic])[topic].result(timeout=30)


if __name__ == "__main__":
    main()
