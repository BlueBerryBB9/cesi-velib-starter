#!/usr/bin/env python3

import json
import logging
import os
from datetime import datetime, timezone

import requests

BASE_URL = "https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole"
STATUS_URL = f"{BASE_URL}/station_status.json"
INFO_URL = f"{BASE_URL}/station_information.json"
TIMEOUT_SECONDS = int(os.getenv("VELIB_HTTP_TIMEOUT_SECONDS", "20"))
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "velib-stations")

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


def fetch_stations(url):
    response = requests.get(url, timeout=TIMEOUT_SECONDS)
    response.raise_for_status()
    payload = response.json()

    stations = payload.get("data", {}).get("stations")
    if not isinstance(stations, list):
        raise ValueError(f"Réponse GBFS invalide pour {url}: data.stations doit être une liste")
    return stations


def index_station_infos(stations):
    return {
        str(station["station_id"]): station
        for station in stations
        if isinstance(station, dict) and station.get("station_id") is not None
    }


def _optional_int(value, field_name):
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError) as error:
        raise ValueError(f"Valeur invalide pour {field_name}: {value!r}") from error


def _optional_float(value, field_name):
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError) as error:
        raise ValueError(f"Valeur invalide pour {field_name}: {value!r}") from error


def summarize_bike_types(station):
    mechanical = None
    ebike = None
    bike_types = station.get("num_bikes_available_types")

    if bike_types is None:
        return None, None
    if not isinstance(bike_types, list):
        raise ValueError("num_bikes_available_types doit être une liste")

    for bike_type in bike_types:
        if not isinstance(bike_type, dict):
            continue
        if "mechanical" in bike_type:
            value = _optional_int(bike_type["mechanical"], "mechanical")
            if value is not None:
                mechanical = (mechanical or 0) + value
        if "ebike" in bike_type:
            value = _optional_int(bike_type["ebike"], "ebike")
            if value is not None:
                ebike = (ebike or 0) + value

    return mechanical, ebike


def build_message(station, collected_at, station_info=None):
    if not isinstance(station, dict) or station.get("station_id") is None:
        raise ValueError("Station sans station_id")

    station_info = station_info or {}
    mechanical, ebike = summarize_bike_types(station)
    station_id = str(station["station_id"])
    return {
        "station_id": station_id,
        "stationCode": station.get("stationCode"),
        "name": station_info.get("name"),
        "lat": _optional_float(station_info.get("lat"), "lat"),
        "lon": _optional_float(station_info.get("lon"), "lon"),
        "capacity": _optional_int(station_info.get("capacity"), "capacity"),
        "num_bikes_available": _optional_int(
            station.get("num_bikes_available"), "num_bikes_available"
        ),
        "num_docks_available": _optional_int(
            station.get("num_docks_available"), "num_docks_available"
        ),
        "mechanical_bikes_available": mechanical,
        "ebike_bikes_available": ebike,
        "is_installed": _optional_int(station.get("is_installed"), "is_installed"),
        "is_renting": _optional_int(station.get("is_renting"), "is_renting"),
        "is_returning": _optional_int(station.get("is_returning"), "is_returning"),
        "last_reported": _optional_int(station.get("last_reported"), "last_reported"),
        "collected_at": collected_at,
    }


def create_producer():
    from kafka import KafkaProducer
    from kafka.admin import KafkaAdminClient, NewTopic
    from kafka.errors import TopicAlreadyExistsError

    admin = KafkaAdminClient(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        client_id="velib-topic-initializer",
    )
    try:
        if KAFKA_TOPIC not in admin.list_topics():
            try:
                topic_futures = admin.create_topics(
                    [NewTopic(name=KAFKA_TOPIC, num_partitions=1, replication_factor=1)]
                )
                for future in topic_futures.values():
                    future.result()
            except TopicAlreadyExistsError:
                pass
    finally:
        admin.close()

    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda key: str(key).encode("utf-8"),
        acks="all",
        retries=3,
        linger_ms=10,
    )


def publish_snapshot(producer, status_stations, info_stations, collected_at):
    info_by_id = index_station_infos(info_stations)
    futures = []
    rejected = 0

    for station in status_stations:
        try:
            station_id = station.get("station_id") if isinstance(station, dict) else None
            message = build_message(
                station,
                collected_at,
                info_by_id.get(str(station_id)) if station_id is not None else None,
            )
        except ValueError as error:
            rejected += 1
            logger.warning("Station ignorée: %s", error)
            continue

        futures.append(
            producer.send(
                KAFKA_TOPIC,
                key=message["station_id"],
                value=message,
            )
        )

    for future in futures:
        future.get(timeout=30)
    producer.flush()

    logger.info(
        "Publication de %d/%d stations dans %s (%d rejetées)",
        len(futures),
        len(status_stations),
        KAFKA_TOPIC,
        rejected,
    )
    return len(futures)


def collect_once(producer):
    status_stations = fetch_stations(STATUS_URL)
    info_stations = fetch_stations(INFO_URL)
    collected_at = datetime.now(timezone.utc).isoformat()
    return publish_snapshot(producer, status_stations, info_stations, collected_at)


def main():
    producer = create_producer()
    try:
        collect_once(producer)
    finally:
        producer.close()


if __name__ == "__main__":
    main()
