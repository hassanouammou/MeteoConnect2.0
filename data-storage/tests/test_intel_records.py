import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "ingestion" / "mqtt"))
from replay import intel_records


class IntelRecordTests(unittest.TestCase):
    def test_missing_values_keep_their_source_columns(self):
        source_text = (
            "2004-01-01 00:00:00.000000 1 1 20.0 45.0 100.0 2.5\n"
            "2004-01-01 00:00:31.000000 2 1 20.1 45.1  2.5\n"
            "2004-01-01 00:01:02.000000 3 2  45.0 100.0 2.5\n"
            "2004-01-01 00:01:33.000000 4 2    2.5\n"
        )
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "data.txt"
            locations = Path(directory) / "mote_locs.txt"
            source.write_text(source_text, encoding="utf-8")
            locations.write_text("1 0 0\n2 1 1\n", encoding="utf-8")
            with patch.dict(os.environ, {"INTEL_SORT": "false"}):
                rows = list(intel_records(str(source), str(locations)))

        self.assertEqual(len(rows), 4)
        self.assertEqual(rows[1]["temperature"], 20.1)
        self.assertEqual(rows[1]["humidity"], 45.1)
        self.assertIsNone(rows[1]["light"])
        self.assertEqual(rows[1]["battery_v"], 2.5)
        self.assertIsNone(rows[2]["temperature"])
        self.assertEqual(rows[2]["humidity"], 45.0)
        self.assertEqual(rows[2]["light"], 100.0)
        self.assertEqual(rows[2]["battery_v"], 2.5)
        self.assertIsNone(rows[3]["temperature"])
        self.assertIsNone(rows[3]["humidity"])
        self.assertIsNone(rows[3]["light"])
        self.assertEqual(rows[3]["battery_v"], 2.5)


if __name__ == "__main__":
    unittest.main()
