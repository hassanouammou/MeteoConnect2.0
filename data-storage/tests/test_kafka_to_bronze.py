"""Offset safety and deterministic replay without a running broker."""
import sys
import unittest
from pathlib import Path
from unittest.mock import Mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from jobs.kafka_to_bronze import object_destination, store_message, store_batch


def message(payload=b'{"station_id":"ST01"}'):
    msg = Mock()
    msg.value.return_value = payload
    msg.topic.return_value = "meteo"
    msg.partition.return_value = 1
    msg.offset.return_value = 42
    return msg


class ConsumerTests(unittest.TestCase):
    def test_batch_preserves_payloads_and_commits_after_all_writes(self):
        events = []
        client, consumer = Mock(), Mock()
        rows = [message(b'{"station_id":"1","replay_id":"real"}') for _ in range(2)]
        rows[1].offset.return_value = 43
        def put(bucket, name, stream, **kwargs):
            self.assertIn('offsets_42_43_count_2.jsonl', name)
            self.assertEqual(stream.read().splitlines(), [row.value() for row in rows])
            events.append('stored')
        client.put_object.side_effect = put
        consumer.commit.side_effect = lambda **kwargs: events.append('committed')
        self.assertEqual(store_batch(client, consumer, rows), 2)
        self.assertEqual(events, ['stored', 'committed'])
        committed = consumer.commit.call_args.kwargs['offsets'][0]
        self.assertEqual((committed.partition, committed.offset), (1, 44))

    def test_batch_storage_failure_never_commits(self):
        client, consumer = Mock(), Mock()
        client.put_object.side_effect = OSError('Storage unavailable')
        with self.assertRaises(OSError):
            store_batch(client, consumer, [message()])
        consumer.commit.assert_not_called()

    def test_commit_follows_successful_storage_and_preserves_bytes(self):
        events = []
        payload = b'{ "station_id": "ST01", "temperature": 20 }'
        client, consumer, msg = Mock(), Mock(), message(payload)
        def put(bucket, name, stream, **options):
            self.assertEqual(stream.read(), payload)
            events.append("stored")
        client.put_object.side_effect = put
        consumer.commit.side_effect = lambda **kwargs: events.append("committed")
        name = store_message(client, consumer, msg)
        self.assertEqual(events, ["stored", "committed"])
        self.assertEqual(name, object_destination(msg)[1])
        consumer.commit.assert_called_once_with(message=msg, asynchronous=False)

    def test_storage_failure_never_commits(self):
        client, consumer = Mock(), Mock()
        client.put_object.side_effect = OSError("MinIO unavailable")
        with self.assertRaises(OSError):
            store_message(client, consumer, message())
        consumer.commit.assert_not_called()

    def test_commit_failure_propagates_for_restart(self):
        client, consumer = Mock(), Mock()
        consumer.commit.side_effect = RuntimeError("Kafka unavailable")
        with self.assertRaises(RuntimeError):
            store_message(client, consumer, message())
        client.put_object.assert_called_once()

    def test_invalid_payloads_are_archived_before_commit(self):
        for payload in (b"broken", b"[]", b"{}", b'{"station_id":" "}', None):
            with self.subTest(payload=payload):
                client, consumer, msg = Mock(), Mock(), message(payload)
                self.assertTrue(store_message(client, consumer, msg).startswith("rejected/invalid/"))
                consumer.commit.assert_called_once()

    def test_station_cannot_create_extra_prefix_levels(self):
        _, name = object_destination(message(b'{"station_id":"a/b"}'))
        self.assertTrue(name.startswith("meteo/a%2Fb/"))

    def test_replays_are_isolated_and_keep_kafka_offset(self):
        _, name = object_destination(message(b'{"station_id":"1","replay_id":"intel-abc"}'))
        self.assertEqual(name, "replays/intel-abc/meteo/1/meteo_partition_1_offset_42.json")

    def test_replay_id_cannot_create_extra_prefix_levels(self):
        _, name = object_destination(message(b'{"station_id":"1","replay_id":"a/b"}'))
        self.assertTrue(name.startswith("replays/a%2Fb/meteo/1/"))


if __name__ == "__main__":
    unittest.main()
