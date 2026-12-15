import sys
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from dashboard.recommendations import geocode_address, nearest_station


class DashboardRecommendationTests(unittest.TestCase):
    def test_geocode_address_returns_latitude_then_longitude(self):
        response = Mock()
        response.json.return_value = {
            "features": [{"geometry": {"coordinates": [2.36041, 48.8555]}}]
        }
        with patch("dashboard.recommendations.requests.get", return_value=response) as get:
            coordinates = geocode_address("  10 rue de Rivoli, Paris  ")

        self.assertEqual(coordinates, (48.8555, 2.36041))
        get.assert_called_once_with(
            "https://data.geopf.fr/geocodage/search",
            params={"q": "10 rue de Rivoli, Paris", "index": "address", "limit": 1},
            timeout=10,
        )
        response.raise_for_status.assert_called_once()

    def test_geocode_address_reports_no_results(self):
        response = Mock()
        response.json.return_value = {"features": []}
        with patch("dashboard.recommendations.requests.get", return_value=response):
            with self.assertRaisesRegex(ValueError, "Adresse introuvable"):
                geocode_address("inconnue")

    def test_nearest_station_ranks_available_bikes_and_skips_unusable_stations(self):
        stations = [
            {
                "name": "Nearest but no ebikes",
                "lat": 48.8566,
                "lon": 2.3522,
                "ebike_bikes_available": 0,
            },
            {
                "name": "Nearest available",
                "lat": 48.857,
                "lon": 2.353,
                "ebike_bikes_available": 2,
                "is_installed": 1,
                "is_renting": 1,
            },
            {
                "name": "Closer but not renting",
                "lat": 48.8567,
                "lon": 2.3523,
                "ebike_bikes_available": 5,
                "is_installed": 1,
                "is_renting": 0,
            },
            {
                "name": "Invalid coordinates",
                "lat": None,
                "lon": 2.3522,
                "ebike_bikes_available": 5,
            },
        ]

        station, distance_km = nearest_station(
            stations, 48.8566, 2.3522, "ebike_bikes_available"
        )

        self.assertEqual(station["name"], "Nearest available")
        self.assertGreater(distance_km, 0)
        self.assertLess(distance_km, 0.1)

    def test_nearest_station_returns_no_match_when_type_unavailable(self):
        station, distance_km = nearest_station(
            [{"lat": 48.8566, "lon": 2.3522, "mechanical_bikes_available": 0}],
            48.8566,
            2.3522,
            "mechanical_bikes_available",
        )

        self.assertIsNone(station)
        self.assertIsNone(distance_km)


if __name__ == "__main__":
    unittest.main()
