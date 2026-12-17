"""Check reimport compatibility using the real Intel sample and an in-memory store."""
import hashlib
import json
import sys
import unittest
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from jobs import import_dataset


class MemoryStorage:
    def __init__(self):
        self.objects = {}

    def fput_object(self, bucket, name, path, **options):
        self.objects[(bucket, name)] = Path(path).read_bytes()

    def put_object(self, bucket, name, stream, length, **options):
        self.objects[(bucket, name)] = stream.read()

    def list_objects(self, bucket, prefix, recursive):
        return [SimpleNamespace(object_name=name) for (stored_bucket, name) in self.objects
                if stored_bucket == bucket and name.startswith(prefix)]


class DatasetImportTests(unittest.TestCase):
    def setUp(self):
        self.source = Path(__file__).resolve().parents[2] / "ingestion/mqtt/data/sample_intel.txt"
        digest = hashlib.sha256(self.source.read_bytes()).hexdigest()
        self.prefix = f"datasets/intel-berkeley/measurements/{digest}/"
        self.store = MemoryStorage()

    def run_import(self, batch_size=10000):
        arguments = ["import_dataset.py", "--input", str(self.source), "--batch-size", str(batch_size)]
        with patch.object(sys, "argv", arguments), patch.object(import_dataset, "minio_client", return_value=self.store), redirect_stdout(StringIO()):
            import_dataset.main()
        return json.loads(self.store.objects[("bronze", "datasets/intel-berkeley/manifest.json")])

    def test_reimport_reuses_existing_archive_names(self):
        # This is the object name produced before the directory reorganization.
        self.store.objects[("bronze", self.prefix + "part-00000.json")] = b"previous archive"
        manifest = self.run_import()
        first_import = self.store.objects.copy()
        self.run_import()
        self.assertEqual(self.store.objects, first_import)
        self.assertEqual(len(self.store.objects), 3)  # original source, batch, manifest
        self.assertEqual(manifest["parsed_measurements"], 5)
        self.assertEqual(len(json.loads(self.store.objects[("bronze", self.prefix + "part-00000.json")])), 5)
        self.assertEqual(self.store.objects[("bronze", "datasets/intel-berkeley/source/data.txt")], self.source.read_bytes())

    def test_different_batch_sizes_do_not_mix_archives(self):
        default = self.run_import()
        smaller_batches = self.run_import(batch_size=2)
        self.assertEqual(smaller_batches["bronze_files"], 3)
        self.assertEqual(smaller_batches["parsed_measurements"], 5)
        self.assertEqual(len(self.store.list_objects("bronze", self.prefix, True)), 1)
        self.assertEqual(self.run_import(), default)

    def test_unexpected_files_prevent_manifest_publication(self):
        self.store.objects[("bronze", self.prefix + "batch_index-00000.json")] = b"old naming bug"
        with self.assertRaisesRegex(RuntimeError, "unexpected batch files"):
            self.run_import()
        self.assertNotIn(("bronze", "datasets/intel-berkeley/manifest.json"), self.store.objects)


if __name__ == "__main__":
    unittest.main()
