# Databricks notebook source
# MAGIC %run ../../config/gcp

# COMMAND ----------

import json
from datetime import datetime
from zoneinfo import ZoneInfo

RAW_WEATHER_PATH = "gs://flying-delays/raw/weather/*.json"
CLEAN_WEATHER_PATH = "gs://flying-delays/clean/weather"
FEATURES = [
    "temperature_2m",
    "precipitation",
    "snowfall",
    "wind_speed_10m",
    "cloud_cover",
    "weather_code",
]


def parse_weather_file(item: tuple[str, str]) -> tuple[str, dict]:
    path = item[0]
    text = item[1]
    iata_code = path.split("/")[-1].replace(".json", "")
    return iata_code, json.loads(text)


def to_hourly_rows(item: tuple[str, dict]) -> list[tuple]:
    iata_code = item[0]
    data = item[1]
    hourly = data["hourly"]
    timezone = ZoneInfo(data["timezone"])

    # Initialize rows
    rows = []
    seen_hours = set()

    # Go through the position of every hour within the queried date range
    for i in range(len(hourly["time"])):
        # Get local time of the hour
        local_time = datetime.fromtimestamp(hourly["time"][i], timezone)
        date = local_time.strftime("%Y-%m-%d")
        hour = local_time.hour

        # Record dates and hours to account for duplicates from daylights savings
        if (date, hour) in seen_hours:
            continue
        seen_hours.add((date, hour))

        # Flatten list and append rows
        values = [hourly[feature][i] for feature in FEATURES]
        rows.append((iata_code, date, hour) + tuple(values))
    return rows


# COMMAND ----------

sc = spark.sparkContext
set_spark_credentials(sc)

# COMMAND ----------

# Get an rdd with one item per file (file path, file contents)
raw = sc.wholeTextFiles(RAW_WEATHER_PATH)

# Extract IATA Code and process data
weather_2025 = (
    raw.map(parse_weather_file)
    .flatMap(to_hourly_rows)
    .filter(lambda row: row[1].startswith("2025"))
)

# Turn it into a csv
weather_lines = weather_2025.map(lambda row: ",".join(str(value) for value in row))

# COMMAND ----------

# Delete folder and rebuild
dbutils.fs.rm(CLEAN_WEATHER_PATH, True)
weather_lines.saveAsTextFile(CLEAN_WEATHER_PATH)

saved = sc.textFile(CLEAN_WEATHER_PATH)
print(saved.count())
print(saved.take(2))
