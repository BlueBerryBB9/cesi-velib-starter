import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

try:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from velib_streaming import STATE_SCHEMA, _mark_station_changes
except ImportError:
    SparkSession = None


@unittest.skipIf(SparkSession is None, "PySpark is required for Spark state tests")
class SparkDeduplicationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("velib-dedup-tests")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def _station(self, bikes, collected_at, offset):
        return {
            "station_id": "station-1",
            "stationCode": "1001",
            "name": "Station A",
            "lat": 48.8,
            "lon": 2.3,
            "capacity": 20,
            "num_bikes_available": bikes,
            "num_docks_available": 10,
            "mechanical_bikes_available": bikes,
            "ebike_bikes_available": 0,
            "is_installed": 1,
            "is_renting": 1,
            "is_returning": 1,
            "last_reported": 1_700_000_000,
            "collected_at": collected_at,
            "event_time": collected_at,
            "source_partition": 0,
            "source_offset": offset,
        }

    def test_suppresses_unchanged_station_state_even_when_collected_at_changes(self):
        initial = self.spark.createDataFrame(
            [self._station(4, "2026-12-15T08:00:00Z", 1)]
        ).withColumn("event_time", F.to_timestamp("event_time"))
        state_hash = _mark_station_changes(
            initial,
            self.spark.createDataFrame([], STATE_SCHEMA).select(
                F.col("station_id").alias("_state_station_id"),
                F.col("state_hash").alias("_persisted_state_hash"),
            ),
        ).select("state_hash").first()["state_hash"]
        previous = self.spark.createDataFrame(
            [("station-1", state_hash)],
            ["_state_station_id", "_persisted_state_hash"],
        )
        repeated = self.spark.createDataFrame(
            [self._station(4, "2026-12-15T08:01:00Z", 2)]
        ).withColumn("event_time", F.to_timestamp("event_time"))

        changes = _mark_station_changes(repeated, previous)

        self.assertEqual(changes.count(), 0)

    def test_keeps_real_state_transitions_including_return_to_previous_value(self):
        initial = self.spark.createDataFrame(
            [self._station(4, "2026-12-15T08:00:00Z", 1)]
        ).withColumn("event_time", F.to_timestamp("event_time"))
        initial_state = _mark_station_changes(
            initial,
            self.spark.createDataFrame([], STATE_SCHEMA).select(
                F.col("station_id").alias("_state_station_id"),
                F.col("state_hash").alias("_persisted_state_hash"),
            ),
        ).select("state_hash").first()["state_hash"]
        previous = self.spark.createDataFrame(
            [("station-1", initial_state)],
            ["_state_station_id", "_persisted_state_hash"],
        )
        incoming = self.spark.createDataFrame(
            [
                self._station(2, "2026-12-15T08:01:00Z", 2),
                self._station(4, "2026-12-15T08:02:00Z", 3),
            ]
        ).withColumn("event_time", F.to_timestamp("event_time"))

        changes = _mark_station_changes(incoming, previous)

        self.assertEqual(
            [row.num_bikes_available for row in changes.orderBy("source_offset").collect()],
            [2, 4],
        )

if __name__ == "__main__":
    unittest.main()
