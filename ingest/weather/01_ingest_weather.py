# Databricks notebook source
# MAGIC %run ../../config/gcp

# COMMAND ----------

import time

import requests

RAW_WEATHER_PREFIX = "raw/weather"
CLEAN_AIRPORTS_PREFIX = "clean/airports/part-"
AIRPORT_COLUMNS = [8, 4, 5]

WEATHER_URL = "https://archive-api.open-meteo.com/v1/archive"
FEATURES = [
    "temperature_2m",
    "precipitation",
    "snowfall",
    "wind_speed_10m",
    "cloud_cover",
    "weather_code",
]
START_DATE = "2024-12-31"
END_DATE = "2026-01-01"


def fetch_weather(latitude: float, longitude: float) -> str:
    params = {
        "latitude": latitude,
        "longitude": longitude,
        "start_date": START_DATE,
        "end_date": END_DATE,
        "hourly": ",".join(FEATURES),
        "timezone": "auto",
        "timeformat": "unixtime",
    }
    for attempt in range(3):
        try:
            response = requests.get(WEATHER_URL, params=params, timeout=60)
            response.raise_for_status()
            return response.text
        except requests.RequestException:
            if attempt == 2:
                raise
            time.sleep(60)


bucket = get_bucket()
airports = retrieve_data_from_gcs(bucket, CLEAN_AIRPORTS_PREFIX, AIRPORT_COLUMNS)

for iata_code, latitude, longitude in airports:
    if bucket.blob(f"{RAW_WEATHER_PREFIX}/{iata_code}.json").exists():
        print(f"Skipping{iata_code}, already saved")
        continue
    raw_text = fetch_weather(float(latitude), float(longitude))
    path = upload_to_gcs(
        bucket, f"{RAW_WEATHER_PREFIX}/{iata_code}.json", raw_text, "application/json"
    )
    time.sleep(5)


for blob in bucket.list_blobs(prefix=RAW_WEATHER_PREFIX):
    print(f"{blob.name}: {blob.size:,} bytes")
