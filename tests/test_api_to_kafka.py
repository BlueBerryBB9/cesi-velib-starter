import importlib.util
import sys
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "airflow" / "scripts"))

from api_to_kafka import (
    build_message,
    create_producer,
    index_station_infos,
    publish_snapshot,
)


class CompletedFuture:
    def get(self, timeout=None):
        return None


class ApiToKafkaTests(unittest.TestCase):
    def test_build_message_merges_optional_station_information(self):
        message = build_message(
            {
                "station_id": 123,
                "num_bikes_available": 8,
                "num_docks_available": 4,
                "num_bikes_available_types": [{"mechanical": 3}, {"ebike": 5}],
                "last_reported": 1_700_000_000,
            },
            "2026-12-15T08:00:00+00:00",
            {"name": "Station A", "lat": 48.8, "lon": 2.3, "capacity": 20},
        )

        self.assertEqual(message["station_id"], "123")
        self.assertEqual(message["name"], "Station A")
        self.assertEqual(message["mechanical_bikes_available"], 3)
        self.assertEqual(message["ebike_bikes_available"], 5)
        self.assertEqual(message["last_reported"], 1_700_000_000)
        self.assertEqual(message["collected_at"], "2026-12-15T08:00:00+00:00")

    def test_index_station_infos_normalizes_station_ids(self):
        indexed = index_station_infos(
            [{"station_id": 123, "name": "Station A"}, {"name": "No ID"}]
        )

        self.assertEqual(indexed["123"]["name"], "Station A")

    def test_build_message_does_not_invent_missing_bike_type_counts(self):
        message = build_message(
            {
                "station_id": 123,
                "num_bikes_available_types": [{"mechanical": 3}],
            },
            "2026-12-15T08:00:00+00:00",
        )

        self.assertEqual(message["mechanical_bikes_available"], 3)
        self.assertIsNone(message["ebike_bikes_available"])

    def test_publish_snapshot_uses_station_id_as_kafka_key(self):
        producer = Mock()
        producer.send.return_value = CompletedFuture()
        producer.flush.return_value = None

        count = publish_snapshot(
            producer,
            [{"station_id": 123, "num_bikes_available": 1}],
            [{"station_id": "123", "name": "Station A"}],
            "2026-12-15T08:00:00+00:00",
        )

        self.assertEqual(count, 1)
        producer.send.assert_called_once()
        args, kwargs = producer.send.call_args
        self.assertEqual(args[0], "velib-stations")
        self.assertEqual(kwargs["key"], "123")
        self.assertEqual(kwargs["value"]["name"], "Station A")
        producer.flush.assert_called_once()

    @unittest.skipUnless(importlib.util.find_spec("kafka"), "kafka-python is required")
    def test_create_producer_initializes_missing_topic(self):
        created = Mock()
        with (
            patch("kafka.admin.KafkaAdminClient") as admin_client_class,
            patch("kafka.KafkaProducer") as producer_class,
        ):
            admin = admin_client_class.return_value
            admin.list_topics.return_value = set()
            admin.create_topics.return_value = {"velib-stations": created}

            producer = create_producer()

        admin.create_topics.assert_called_once()
        created.result.assert_called_once()
        admin.close.assert_called_once()
        self.assertIs(producer, producer_class.return_value)


if __name__ == "__main__":
    unittest.main()
