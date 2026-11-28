import requests

# Weather API Variables
WEATHER_URL = "https://archive-api.open-meteo.com/v1/archive"
FEATURES = [
    "temperature_2m",
    "precipitation",
    "snowfall",
    "wind_speed_10m",
    "cloud_cover",
    "weather_code",
]


def fetch_weather(latitude: float, longitude: float) -> str:
    params = {
        "latitude": latitude,
        "longitude": longitude,
        "start_date": "2024-12-31",  # Added a one day buffer to account for daylight savings
        "end_date": "2026-01-01",
        "hourly": ",".join(FEATURES),
        "timezone": "auto",
        "timeformat": "unixtime",
    }
    response = requests.get(WEATHER_URL, params=params, timeout=60)
    response.raise_for_status()
    return response.text


if __name__ == "__main__":
    raw = fetch_weather(33.6367, -84.428101)  # ATL coordinates
    print(raw[:300])
