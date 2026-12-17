"""Detect changed, missing or duplicate transport payloads."""
import json
import sys
import unittest
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from jobs.replay_dataset import checksum, verify_objects


class ReplayTests(unittest.TestCase):
    def setUp(self):
        self.raw = json.dumps({"replay_id": "intel-test", "station_id": "1"}).encode()
        self.obj = SimpleNamespace(object_name="replays/intel-test/meteo/1/meteo_partition_2_offset_7.json")
        self.client = Mock()
        def read(*args):
            response = BytesIO(self.raw)
            response.release_conn = Mock()
            return response
        self.client.get_object.side_effect = read

    def test_preserved_payload_returns_kafka_offsets(self):
        self.assertEqual(verify_objects(self.client, [self.obj], 1, checksum(self.raw), "intel-test"), {2: 7})

    def test_jsonl_batches_are_verified_record_by_record(self):
        self.obj.object_name = 'replays/intel-test/meteo/batches/meteo_partition_2_offsets_7_8_count_2.jsonl'
        response = BytesIO(self.raw + b'\n' + self.raw + b'\n')
        response.release_conn = Mock()
        self.client.get_object.side_effect = None
        self.client.get_object.return_value = response
        self.assertEqual(verify_objects(self.client, [self.obj], 2, (2 * checksum(self.raw)) % (1 << 256), 'intel-test'), {2: 8})

    def test_changed_payload_is_rejected(self):
        with self.assertRaisesRegex(RuntimeError, "do not match"):
            verify_objects(self.client, [self.obj], 1, checksum(b"other payload"), "intel-test")

    def test_missing_or_duplicate_messages_are_rejected(self):
        for objects in ([], [self.obj, self.obj]):
            with self.subTest(count=len(objects)), self.assertRaisesRegex(RuntimeError, "do not match"):
                verify_objects(self.client, objects, 1, checksum(self.raw), "intel-test")

    def test_another_replay_is_rejected(self):
        with self.assertRaisesRegex(RuntimeError, "Unexpected replay"):
            verify_objects(self.client, [self.obj], 1, checksum(self.raw), "different-run")


if __name__ == "__main__":
    unittest.main()
