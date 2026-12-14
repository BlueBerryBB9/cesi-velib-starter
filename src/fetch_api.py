import requests

def fetch_json(url):
    response = requests.get(url, timeout=TIMEOUT_SECONDS)
    response.raise_for_status()
    return response.json()


status_payload = fetch_json(STATUS_URL)
info_payload = fetch_json(INFO_URL)
