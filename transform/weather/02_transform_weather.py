import json

from pyspark import SparkContext

RAW_WEATHER_PATH = "/Users/andres/Documents/flight-delays/sample_data/*.json"
CLEAN_WEATHER_PATH = "/Users/andres/Documents/flight-delays/sample_data/clean_weather"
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


sc = SparkContext("local[*]", "weather_transform")

# Get an rdd with one item per file (file path, file contents)
raw = sc.wholeTextFiles(RAW_WEATHER_PATH)

# Extract IATA Code and json from each item
airports = raw.map(parse_weather_file)

print(airports.keys().collect())

iata_code, data = airports.first()
print(iata_code, data["timezone"])
print(list(data["hourly"].keys()))
print(len(data["hourly"]["time"]))
