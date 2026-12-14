import requests

BASE_URL = "https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole"
STATUS_URL = f"{BASE_URL}/station_status.json"
INFO_URL = f"{BASE_URL}/station_information.json"

REFRESH_SECONDS = 60
MAX_STATIONS = 20
TIMEOUT_SECONDS = 20


def fetch_json(url):
    response = requests.get(url, timeout=TIMEOUT_SECONDS)
    response.raise_for_status()
    return response.json()


status_payload = fetch_json(STATUS_URL)
info_payload = fetch_json(INFO_URL)
