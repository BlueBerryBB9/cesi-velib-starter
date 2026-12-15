import math
from collections.abc import Mapping, Sequence
from typing import Literal

import requests

GEOCODING_URL = "https://data.geopf.fr/geocodage/search"
BikeCountField = Literal[
    "mechanical_bikes_available", "ebike_bikes_available"
]
Station = Mapping[str, object]


def geocode_address(address: str) -> tuple[float, float]:
    query = address.strip()
    if not query:
        raise ValueError("Saisissez une adresse.")

    response = requests.get(
        GEOCODING_URL,
        params={"q": query, "index": "address", "limit": 1},
        timeout=10,
    )
    response.raise_for_status()
    try:
        payload = response.json()
    except ValueError as error:
        raise ValueError("Le service de géocodage a renvoyé une réponse invalide.") from error

    features = payload.get("features") if isinstance(payload, dict) else None
    if not isinstance(features, list) or not features:
        raise ValueError("Adresse introuvable. Essayez avec une adresse plus précise.")

    feature = features[0]
    geometry = feature.get("geometry") if isinstance(feature, dict) else None
    coordinates = geometry.get("coordinates") if isinstance(geometry, dict) else None
    if (
        not isinstance(coordinates, list)
        or len(coordinates) < 2
        or not _is_finite_number(coordinates[0])
        or not _is_finite_number(coordinates[1])
    ):
        raise ValueError("Le service de géocodage n'a pas renvoyé de coordonnées valides.")

    longitude, latitude = coordinates[:2]
    if not -180 <= longitude <= 180 or not -90 <= latitude <= 90:
        raise ValueError("Le service de géocodage a renvoyé des coordonnées invalides.")
    return latitude, longitude


def nearest_station(
    stations: Sequence[Station],
    latitude: float,
    longitude: float,
    bike_count_field: BikeCountField,
) -> tuple[Station | None, float | None]:
    if (
        not _is_finite_number(latitude)
        or not _is_finite_number(longitude)
        or not -90 <= latitude <= 90
        or not -180 <= longitude <= 180
    ):
        raise ValueError("Les coordonnées de recherche sont invalides.")

    nearest: Station | None = None
    nearest_distance: float | None = None
    for station in stations:
        count = station.get(bike_count_field)
        station_latitude = station.get("lat")
        station_longitude = station.get("lon")
        if (
            not _is_finite_number(count)
            or count <= 0
            or station.get("is_installed") == 0
            or station.get("is_renting") == 0
            or not _is_finite_number(station_latitude)
            or not _is_finite_number(station_longitude)
            or not -90 <= station_latitude <= 90
            or not -180 <= station_longitude <= 180
        ):
            continue

        distance = _distance_km(
            latitude, longitude, station_latitude, station_longitude
        )
        if nearest_distance is None or distance < nearest_distance:
            nearest = station
            nearest_distance = distance

    return nearest, nearest_distance


def _distance_km(
    latitude: float,
    longitude: float,
    other_latitude: float,
    other_longitude: float,
) -> float:
    latitude_delta = math.radians(other_latitude - latitude)
    longitude_delta = math.radians(other_longitude - longitude)
    haversine = (
        math.sin(latitude_delta / 2) ** 2
        + math.cos(math.radians(latitude))
        * math.cos(math.radians(other_latitude))
        * math.sin(longitude_delta / 2) ** 2
    )
    return 6371.0088 * 2 * math.asin(math.sqrt(min(1.0, haversine)))


def _is_finite_number(value: object) -> bool:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
    )
