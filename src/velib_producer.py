#!/usr/bin/env python3

import json
import logging
import os
import time
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer
from kafka.errors import KafkaError

BASE_URL = "https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole"
STATUS_URL = f"{BASE_URL}/station_status.json"
INFOS_URL = f"{BASE_URL}/station_information.json"
TIMEOUT_SECONDS = int(os.getenv("VELIB_HTTP_TIMEOUT_SECONDS", "20"))
REFRESH_SECONDS = int(os.getenv("VELIB_REFRESH_SECONDS", "60"))
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "velib-stations")

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


def fetch_statuses():
    response = requests.get(STATUS_URL, timeout=TIMEOUT_SECONDS)
    response.raise_for_status()
    payload = response.json()

    stations = payload.get("data", {}).get("stations")
    if not isinstance(stations, list):
        raise ValueError("Reponse JSON invalide: data.stations doit etre une liste")

    return stations

def fetch_infos():
    response = requests.get(INFOS_URL, timeout=TIMEOUT_SECONDS)
    response.raise_for_status()
    payload = response.json()

    stations = payload.get("data", {}).get("stations")
    if not isinstance(stations, list):
        raise ValueError("Reponse JSON invalide: data.stations doit etre une liste")

    return stations


def index_station_infos(stations):
    return {
        str(station["station_id"]): station
        for station in stations
        if station.get("station_id") is not None
    }


def summarize_bike_types(station):
    mechanical = None
    ebike = None
    bike_types = station.get("num_bikes_available_types")

    if isinstance(bike_types, list):
        for bike_type in bike_types:
            if not isinstance(bike_type, dict):
                continue
            if "mechanical" in bike_type:
                mechanical = bike_type["mechanical"]
            if "ebike" in bike_type:
                ebike = bike_type["ebike"]

    return mechanical, ebike


def build_message(station, collected_at, station_info=None):
    if "station_id" not in station:
        raise ValueError("Station sans station_id")

    mechanical, ebike = summarize_bike_types(station)
    station_info = station_info or {}
    message = {
        "station_id": station["station_id"],
        "stationCode": station.get("stationCode"),
        "name": station_info.get("name"),
        "lat": station_info.get("lat"),
        "lon": station_info.get("lon"),
        "capacity": station_info.get("capacity"),
        "num_bikes_available": station.get("num_bikes_available"),
        "num_docks_available": station.get("num_docks_available"),
        "mechanical_bikes_available": mechanical,
        "ebike_bikes_available": ebike,
        "is_installed": station.get("is_installed"),
        "is_renting": station.get("is_renting"),
        "is_returning": station.get("is_returning"),
        "last_reported": station.get("last_reported"),
        "collected_at": collected_at,
    }
    return message


def create_producer():
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda key: str(key).encode("utf-8"),
        acks="all",
        retries=3,
        linger_ms=10,
    )


def collect_once(producer):
    stations = fetch_statuses()
    infos_by_id = index_station_infos(fetch_infos())
    collected_at = datetime.now(timezone.utc).isoformat()
    published = 0

    for station in stations:
        try:
            station_info = infos_by_id.get(str(station.get("station_id")))
            message = build_message(station, collected_at, station_info)
            producer.send(
                KAFKA_TOPIC,
                key=message["station_id"],
                value=message,
            )
            published += 1
        except (TypeError, ValueError) as error:
            logger.warning("Station ignoree: %s", error)

    producer.flush()
    logger.info("Publication de %d/%d stations dans %s", published, len(stations), KAFKA_TOPIC)


def main():
    producer = create_producer()
    logger.info(
        "Producteur demarre: API=%s topic=%s kafka=%s intervalle=%ds",
        STATUS_URL,
        KAFKA_TOPIC,
        KAFKA_BOOTSTRAP_SERVERS,
        REFRESH_SECONDS,
    )

    try:
        while True:
            try:
                collect_once(producer)
            except requests.exceptions.HTTPError as error:
                logger.error("Erreur HTTP: %s", error)
            except requests.exceptions.RequestException as error:
                logger.error("Erreur reseau: %s", error)
            except json.JSONDecodeError as error:
                logger.error("Erreur JSON: %s", error)
            except ValueError as error:
                logger.error("Erreur de validation JSON: %s", error)
            except KafkaError as error:
                logger.error("Erreur Kafka: %s", error)

            time.sleep(REFRESH_SECONDS)
    except KeyboardInterrupt:
        logger.info("Arret demande")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
