"""Forward MQTT measurements; acknowledge MQTT after Kafka delivery."""
import json
import os
from pathlib import Path

import paho.mqtt.client as mqtt
from confluent_kafka import Producer

READY = Path("/tmp/atmosiq6.0-bridge-ready")


def main():
    READY.unlink(missing_ok=True)
    producer = Producer({
        "bootstrap.servers": os.getenv("KAFKA_SERVER", "localhost:9094"),
        "acks": "all",
    })
    topic = os.getenv("KAFKA_TOPIC", "meteo")
    producer.list_topics(topic=topic, timeout=20)
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                         client_id="bridge-meteo", clean_session=False,
                         manual_ack=True)
    failures = []
    counts = {"delivered": 0, "invalid": 0}

    def on_connect(client, userdata, flags, reason_code, properties):
        if not reason_code.is_failure:
            client.subscribe("meteo/#", qos=1)

    def on_subscribe(client, userdata, mid, reason_codes, properties):
        if any(code.is_failure for code in reason_codes):
            failures.append("MQTT subscription rejected")
            client.disconnect()
            return
        READY.touch()
        print("READY: MQTT meteo/# -> Kafka " + topic, flush=True)

    def on_disconnect(client, userdata, flags, reason_code, properties):
        READY.unlink(missing_ok=True)

    def on_message(client, userdata, message):
        try:
            data = json.loads(message.payload)
            station = str(data["station_id"])
        except (ValueError, KeyError, TypeError):
            counts["invalid"] += 1
            client.ack(message.mid, message.qos)
            return

        def delivered(error, record):
            if error:
                failures.append(str(error))
                client.disconnect()
            else:
                client.ack(message.mid, message.qos)
                counts["delivered"] += 1

        try:
            producer.produce(topic, key=station, value=message.payload,
                             on_delivery=delivered)
        except Exception as error:
            failures.append(str(error))
            client.disconnect()

    client.on_connect = on_connect
    client.on_subscribe = on_subscribe
    client.on_disconnect = on_disconnect
    client.on_message = on_message
    client.connect(os.getenv("MQTT_HOST", "localhost"),
                   int(os.getenv("MQTT_PORT", "1883")))
    try:
        while not failures:
            result = client.loop(timeout=0.1)
            producer.poll(0)
            if result != mqtt.MQTT_ERR_SUCCESS:
                raise RuntimeError("MQTT connection lost; restarting bridge")
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush(30)
        READY.unlink(missing_ok=True)
        client.disconnect()
        print(json.dumps(counts), flush=True)
    if failures:
        raise RuntimeError("Kafka delivery failed: " + failures[0])


if __name__ == "__main__":
    main()
