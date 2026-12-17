import unittest
from datetime import datetime, timedelta
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession
from data_processing.common import CSV_SCHEMA

from data_processing.quality_and_processing import (
    build_quality_metrics,
    build_weather_statistics,
    classify_measurements,
)
from data_processing.temperature_forecast import prepare_forecast_rows, train_forecast


class ProcessingTests(unittest.TestCase):
    def test_station_with_only_invalid_readings_remains_visible(self):
        source = self.spark.createDataFrame([('broken', '2026-01-01T00:00:00Z', '999', '50', None)], CSV_SCHEMA)
        _, stations = build_weather_statistics(classify_measurements(source))
        station = stations.first()
        self.assertEqual(station.station_id, 'broken')
        self.assertEqual(station.valid_measurements, 0)
        self.assertEqual(station.total_measurements, 1)

    def test_real_forecast_is_beyond_last_observation(self):
        start = datetime(2004, 3, 1)
        source = self.spark.createDataFrame([
            ('1', (start + timedelta(minutes=i)).isoformat(), str(20 + i * 0.05), str(40 + i % 3), None)
            for i in range(48)
        ], CSV_SCHEMA)
        with TemporaryDirectory() as target:
            train_forecast(self.spark, source, 'test', target, target + '/model')
            future = self.spark.read.parquet(target + '/future_forecasts').first()
            self.assertEqual(future.measurement_ts, start + timedelta(minutes=47))
            self.assertEqual(future.target_time, start + timedelta(minutes=48))
            status = self.spark.read.json(target + '/forecast_status').first()
            self.assertEqual(status.status, 'trained')

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("AtmosIQ-processing-tests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_quality_flags_preserve_invalid_and_duplicate_rows(self):
        rows = [
            ("ST-OK", "2026-01-01T00:00:00Z", "20.0", "50.0", "1010.0"),
            ("ST-TEMP", "2026-01-01T00:00:00Z", "65.0", "50.0", "1010.0"),
            ("ST-HUM", "2026-01-01T00:00:00Z", "20.0", "145.0", "1010.0"),
            ("ST-MISS", "2026-01-01T00:00:00Z", None, "50.0", "1010.0"),
            ("ST-TYPE", "2026-01-01T00:00:00Z", "warm", "50.0", "1010.0"),
            ("ST-TIME", "not-a-timestamp", "20.0", "50.0", "1010.0"),
            ("ST-DUP", "2026-01-01T00:00:00Z", "20.0", "50.0", "1010.0"),
            ("ST-DUP", "2026-01-01T00:00:00Z", "20.0", "50.0", "1010.0"),
            ("ST-JUMP", "2026-01-01T00:00:00Z", "10.0", "50.0", "1010.0"),
            ("ST-JUMP", "2026-01-01T00:05:00Z", "30.0", "50.0", "1010.0"),
            ("ST-STUCK", "2026-01-01T00:00:00Z", "5.0", "50.0", "1010.0"),
            ("ST-STUCK", "2026-01-01T00:05:00Z", "5.0", "50.0", "1010.0"),
            ("ST-STUCK", "2026-01-01T00:10:00Z", "5.0", "50.0", "1010.0"),
            ("ST-STUCK", "2026-01-01T00:15:00Z", "5.0", "50.0", "1010.0"),
            ("ST-STUCK", "2026-01-01T00:20:00Z", "5.0", "50.0", "1010.0"),
        ]
        source = self.spark.createDataFrame(
            rows,
            CSV_SCHEMA,
        )

        checked = classify_measurements(source)
        by_station = {
            row.station_id: row
            for row in checked.select(
                "station_id", "is_valid", "anomaly_types"
            ).collect()
            if row.station_id not in ("ST-DUP", "ST-JUMP", "ST-STUCK")
        }
        self.assertTrue(by_station["ST-OK"].is_valid)
        self.assertIn("temperature_out_of_range", by_station["ST-TEMP"].anomaly_types)
        self.assertIn("humidity_out_of_range", by_station["ST-HUM"].anomaly_types)
        self.assertIn("missing_temperature", by_station["ST-MISS"].anomaly_types)
        self.assertIn("invalid_temperature_type", by_station["ST-TYPE"].anomaly_types)
        self.assertIn("invalid_timestamp", by_station["ST-TIME"].anomaly_types)
        jump_rows = (
            checked.filter("station_id = 'ST-JUMP'")
            .orderBy("measurement_ts")
            .collect()
        )
        self.assertIn("temperature_jump", jump_rows[1].anomaly_types)
        stuck_rows = (
            checked.filter("station_id = 'ST-STUCK'")
            .orderBy("measurement_ts")
            .collect()
        )
        self.assertNotIn("temperature_stuck", stuck_rows[3].anomaly_types)
        self.assertIn("temperature_stuck", stuck_rows[4].anomaly_types)
        duplicate_rows = checked.filter("station_id = 'ST-DUP'").collect()
        self.assertEqual(len(duplicate_rows), 2)
        self.assertTrue(
            all(
                "duplicate_station_timestamp" in row.anomaly_types
                for row in duplicate_rows
            )
        )
        self.assertEqual(checked.count(), len(rows))

    def test_quality_metrics_and_hourly_statistics(self):
        source = self.spark.createDataFrame(
            [
                ("ST-1", "2026-01-01T10:00:00Z", "10.0", "40.0", None),
                ("ST-1", "2026-01-01T10:20:00Z", "14.0", "60.0", None),
                ("ST-1", "2026-01-01T11:00:00Z", "12.0", "50.0", None),
                ("ST-1", "2026-01-01T11:10:00Z", "70.0", "50.0", None),
            ],
            CSV_SCHEMA,
        )
        checked = classify_measurements(source)

        quality = build_quality_metrics(checked).first()
        hourly, station = build_weather_statistics(checked)
        first_hour = hourly.filter("hour = TIMESTAMP '2026-01-01 10:00:00'").first()
        station_row = station.first()

        self.assertEqual(quality.total_measurements, 4)
        self.assertEqual(quality.invalid_measurements, 1)
        self.assertEqual(first_hour.avg_temperature, 12.0)
        self.assertEqual(first_hour.min_temperature, 10.0)
        self.assertEqual(first_hour.max_temperature, 14.0)
        self.assertEqual(station_row.valid_measurements, 3)

    def test_sensor_alert_requires_five_measurements_and_twenty_percent_anomalies(self):
        rows = [
            ("ST-FEW", f"2026-01-01T00:0{i}:00Z", "70.0", "50.0", None)
            for i in range(4)
        ]
        rows.extend(
            ("ST-LOW", f"2026-01-01T00:{i:02d}:00Z", str(20.0 + i / 10), "145.0" if i == 0 else "50.0", None)
            for i in range(10)
        )
        rows.extend(
            ("ST-HIGH", f"2026-01-01T00:0{i}:00Z", temperature, "50.0", None)
            for i, temperature in enumerate(("70.0", "56.0", "55.0", "54.0", "53.0"))
        )
        checked = classify_measurements(self.spark.createDataFrame(rows, CSV_SCHEMA))
        _, stations = build_weather_statistics(checked)
        by_station = {row.station_id: row for row in stations.collect()}

        self.assertFalse(by_station["ST-FEW"].potentially_problematic)
        self.assertFalse(by_station["ST-LOW"].potentially_problematic)
        self.assertTrue(by_station["ST-HIGH"].potentially_problematic)
        self.assertEqual(by_station["ST-HIGH"].anomalous_percent, 20.0)

    def test_forecast_label_is_the_next_observation_for_each_station(self):
        source = self.spark.createDataFrame(
            [
                ("ST-1", "2026-01-01T10:00:00Z", "10.0", "40.0", None),
                ("ST-1", "2026-01-01T10:10:00Z", "12.0", "42.0", None),
                ("ST-1", "2026-01-01T10:20:00Z", "14.0", "44.0", None),
            ],
            CSV_SCHEMA,
        )

        next_observation = prepare_forecast_rows(source).orderBy("measurement_ts").first()
        two_observations_ahead = (
            prepare_forecast_rows(source, horizon_steps=2)
            .orderBy("measurement_ts")
            .first()
        )

        self.assertEqual(next_observation.label, 12.0)
        self.assertEqual(
            next_observation.target_time,
            datetime(2026, 1, 1, 10, 10),
        )
        self.assertEqual(two_observations_ahead.label, 14.0)


if __name__ == "__main__":
    unittest.main()
