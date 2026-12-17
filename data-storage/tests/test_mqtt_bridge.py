"""MQTT acknowledgement must follow successful Kafka delivery."""
import importlib.util
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

path = Path(__file__).resolve().parents[2] / "ingestion/bridge.py"
spec = importlib.util.spec_from_file_location("atmosiq_bridge", path)
bridge = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bridge)


class BridgeTests(unittest.TestCase):
    def exercise(self, payload, delivery_error=None):
        client, producer = Mock(), Mock()
        message = SimpleNamespace(payload=payload, mid=17, qos=1)

        def loop(**kwargs):
            client.on_connect(client, None, None, SimpleNamespace(is_failure=False), None)
            client.on_subscribe(client, None, 1, [SimpleNamespace(is_failure=False)], None)
            client.on_message(client, None, message)
            if producer.produce.called:
                client.ack.assert_not_called()
                callback = producer.produce.call_args.kwargs["on_delivery"]
                callback(delivery_error, Mock())
            if delivery_error:
                return bridge.mqtt.MQTT_ERR_SUCCESS
            raise KeyboardInterrupt

        client.loop.side_effect = loop
        with patch.object(bridge.mqtt, "Client", return_value=client), \
                patch.object(bridge, "Producer", return_value=producer), \
                patch.object(bridge, "READY", Mock()):
            if delivery_error:
                with self.assertRaisesRegex(RuntimeError, "Kafka delivery failed"):
                    bridge.main()
            else:
                bridge.main()
        return client, producer

    def test_successful_kafka_delivery_acknowledges_original_mqtt_message(self):
        raw = b'{ "station_id": "1", "temperature": 22 }'
        client, producer = self.exercise(raw)
        self.assertEqual(producer.produce.call_args.kwargs["value"], raw)
        client.ack.assert_called_once_with(17, 1)

    def test_failed_kafka_delivery_does_not_acknowledge_mqtt(self):
        client, _ = self.exercise(b'{"station_id":"1"}', "broker unavailable")
        client.ack.assert_not_called()

    def test_invalid_json_is_not_forwarded(self):
        client, producer = self.exercise(b"invalid JSON")
        producer.produce.assert_not_called()
        client.ack.assert_called_once_with(17, 1)


if __name__ == "__main__":
    unittest.main()
