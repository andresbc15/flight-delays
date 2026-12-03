# Databricks notebook source
import time

import requests
from google.cloud import storage
from google.oauth2 import service_account

BUCKET_NAME = "flying-delays"
SECRET_SCOPE = "gcp_scope-flying-delays"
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


def get_bucket() -> storage.Bucket:
    project_id = dbutils.secrets.get(scope=SECRET_SCOPE, key="project_id")
    private_key = dbutils.secrets.get(scope=SECRET_SCOPE, key="private_key")
    credentials = service_account.Credentials.from_service_account_info(
        {
            "type": "service_account",
            "project_id": project_id,
            "client_email": dbutils.secrets.get(scope=SECRET_SCOPE, key="client_email"),
            "private_key_id": dbutils.secrets.get(
                scope=SECRET_SCOPE, key="private_key_id"
            ),
            "private_key": private_key.replace("\\n", "\n"),
            "token_uri": "https://oauth2.googleapis.com/token",
        }
    )
    client = storage.Client(project=project_id, credentials=credentials)
    return client.bucket(BUCKET_NAME)


def retrieve_data_from_gcs(
    bucket: storage.Bucket, file_name_prefix: str, column_list: list[int]
) -> list[list[str]]:
    output = []
    for blob in bucket.list_blobs(prefix=file_name_prefix):
        for line in blob.download_as_text().splitlines():
            fields = line.split(",")
            output.append([fields[i] for i in column_list])
    return output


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
    response = requests.get(WEATHER_URL, params=params, timeout=180)
    response.raise_for_status()
    return response.text


def save_raw_weather(bucket: storage.Bucket, iata_code: str, raw_text: str) -> str:
    path = f"{RAW_WEATHER_PREFIX}/{iata_code}.json"
    bucket.blob(path).upload_from_string(raw_text, content_type="application/json")
    return f"gs://{BUCKET_NAME}/{path}"


bucket = get_bucket()
airports = retrieve_data_from_gcs(bucket, CLEAN_AIRPORTS_PREFIX, AIRPORT_COLUMNS)

for iata_code, latitude, longitude in airports:
    if bucket.blob(f"{RAW_WEATHER_PREFIX}/{iata_code}.json").exists():
        print(f"Skipping{iata_code}, already saved")
        continue
    raw_text = fetch_weather(float(latitude), float(longitude))
    path = save_raw_weather(bucket, iata_code, raw_text)
    time.sleep(5)


for blob in bucket.list_blobs(prefix=RAW_WEATHER_PREFIX):
    print(f"{blob.name}: {blob.size:,} bytes")
