# Databricks notebook source
# MAGIC %run ../../config/gcp

# COMMAND ----------

CLEAN_DELAYS_PATH = "gs://flying-delays/clean/delays"
DELAYS_COLUMNS_FILE = "clean/delays_columns.csv"
CLEAN_WEATHER_PATH = "gs://flying-delays/clean/weather"
CLEAN_AIRPORTS_PREFIX = "clean/airports/part-"
AIRPORT_COLUMNS = [8]

# COMMAND ----------

sc = spark.sparkContext
set_spark_credentials(sc)
bucket = get_bucket()

# COMMAND ----------

# Download the flight delays column names
delays_columns = bucket.blob(DELAYS_COLUMNS_FILE).download_as_text().strip().split(",")

# Download the flight delays data
delays = sc.textFile(CLEAN_DELAYS_PATH).map(lambda x: x.split(","))

print(delays.count())
print(dict(zip(delays_columns, delays.first())))

# COMMAND ----------

# delays_columns and their indeces
ORIGIN = delays_columns.index("Origin")
FLIGHT_DATE = delays_columns.index("FlightDate")
CRS_DEP_TIME = delays_columns.index("CRSDepTime")
DEP_DEL15 = delays_columns.index("DepDel15")
CANCELLED = delays_columns.index("Cancelled")

# Save the airports we will filter the data with in a set
airports = {
    row[0]
    for row in retrieve_data_from_gcs(bucket, CLEAN_AIRPORTS_PREFIX, AIRPORT_COLUMNS)
}


def to_flight_row(row: list[str]) -> tuple:
    """
    Take a row in the RDD and format, convert it into the correct types,
    and it into key value pairs
    - key: (airport, date, hour)
    - value: (month, delayed)
    """
    airport = row[ORIGIN]
    date = row[FLIGHT_DATE]
    hour = int(row[CRS_DEP_TIME]) // 100
    month = int(date[5:7])
    delayed = int(float(row[DEP_DEL15]))
    return ((airport, date, hour), (month, delayed))


flights = (
    delays.filter(lambda row: row[ORIGIN] in airports)
    .filter(lambda row: float(row[CANCELLED]) == 0)
    .map(to_flight_row)
)

print(flights.count())
print(flights.take(3))

# COMMAND ----------

# TO DO: add weather columns csv to GCP so we don't hard code this
WEATHER_PRECIPITATION = 4
WEATHER_SNOWFALL = 5


# TO DO: add weather columns to GCP so we don't hard code this
def to_weather_record(row: list[str]) -> tuple:
    airport = row[0]
    date = row[1]
    hour = int(row[2])
    precipitation = float(row[WEATHER_PRECIPITATION])
    return ((airport, date, hour), precipitation)


# Filter out all rows with snow since we will onyl use rain
# Precipitation includes both snow and rain
weather = (
    sc.textFile(CLEAN_WEATHER_PATH)
    .map(lambda x: x.split(","))
    .filter(lambda row: float(row[WEATHER_SNOWFALL]) == 0)
    .map(to_weather_record)
)

print(weather.count())
print(weather.take(3))

# COMMAND ----------

# Joins on (airport, date, hour)
flights_weather = flights.join(weather)

print(flights_weather.count())
print(flights_weather.take(3))

# COMMAND ----------


def to_comparison_record(item: tuple) -> tuple:
    """
    Re-key the joined table
    - from:  ((airport, date, hour), ((month, delayed), precipitation))
    - to: ((airport, month, hour), (delayed, precipitation))
    Date is dropped because it was only needed to match the weather hour.
    """
    airport, date, hour = item[0]
    (month, delayed), precipitation = item[1]
    return ((airport, month, hour), (delayed, precipitation))


# Cache it since dry and rainy flights will use the same data
flights_by_comparison_group = flights_weather.map(to_comparison_record).cache()

# Filter for dry and rainy flighs by preciptation value
dry_flights = flights_by_comparison_group.filter(lambda row: row[1][1] == 0)
rainy_flights = flights_by_comparison_group.filter(lambda row: row[1][1] > 0)

print(dry_flights.count(), rainy_flights.count())
print(rainy_flights.take(3))

# COMMAND ----------

# Get the baseline delay right by airport month and hour
# ((airport, month, hour), (delayed, precipitation))
dry_flights_delay_rate = (
    dry_flights.map(lambda row: (row[0], (row[1][0], 1)))
    # sums the binary table (1 for delayed, 0 for not) and the total counts
    .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
    .mapValues(lambda totals: totals[0] / totals[1])
)

print(dry_flights_delay_rate.count())
print(dry_flights_delay_rate.take(3))

# COMMAND ----------

# Join the dry flights baseline delay rate to rainly flights
rainy_flights_with_dry_rate = rainy_flights.join(dry_flights_delay_rate)

# Rainy flights whose comparison group has no dry flights get dropped by the join
print(rainy_flights.count() - rainy_flights_with_dry_rate.count())


def to_airport_difference(row: tuple) -> tuple:
    """
    Re-key the joined table
    - from:  ((airport, month, hour), ((delayed, precipitation), dry_flights_delay_rate))
    - to: (airport, (delayed - dry_flights_delay_rate, 1))
    Get the difference of the delay and the dry flight delay rate baseline
    """
    airport, month, hour = row[0]
    (delayed, precipitation), dry_flights_delay_rate = row[1]
    return (airport, (delayed - dry_flights_delay_rate, 1))


# Average difference over all its rainy flights
# (airport, (rain sensitivity, number of rainy flights)), most sensitive first
airport_rain_sensitivity = (
    rainy_flights_with_dry_rate.map(to_airport_difference)
    .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
    .mapValues(lambda totals: (totals[0] / totals[1], totals[1]))
    .sortBy(lambda row: row[1][0], ascending=False)
)

for airport, (
    sensitivity_score,
    num_rainy_flights,
) in airport_rain_sensitivity.collect():
    print(
        f"{airport}: {100 * sensitivity_score} percentage points ({num_rainy_flights} rainy flights)"
    )
# COMMAND ----------

# Bucke thte precipitation (mm)
RAIN_BUCKETS = ["0.1–0.4", "0.5–0.9", "1–2.4", "2.5+"]

# If the rain bucket gets 0.10 points or more, that bucket is the delay threshold
THRESHOLD_POINTS = 0.10
MIN_FLIGHTS = 300


def bucket_precipitation(precipitation: float) -> str:
    """Rain bucket label for a rainy hour's precipitation (mm)"""
    if precipitation < 0.5:
        return "0.1–0.4"
    elif precipitation < 1.0:
        return "0.5–0.9"
    elif precipitation < 2.5:
        return "1–2.4"
    else:
        return "2.5+"


def to_airport_bucket_difference(row: tuple) -> tuple:
    """
    Same as to_airport_difference, keyed by airport and rain bucket
    - from:  ((airport, month, hour), ((delayed, precipitation), dry_flights_delay_rate))
    - to: ((airport, rain bucket), (delayed - dry_flights_delay_rate, 1))
    """
    airport, month, hour = row[0]
    (delayed, precipitation), dry_flights_delay_rate = row[1]
    return (
        (airport, bucket_precipitation(precipitation)),
        (delayed - dry_flights_delay_rate, 1),
    )


# Rain sensitivity per airport and rain bucket: the average difference over those rainy flights
# ((airport, rain bucket), (sensitivity, number of rainy flights))
airport_precipitaion_bucket_sensitivity = (
    rainy_flights_with_dry_rate.map(to_airport_bucket_difference)
    .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
    .mapValues(lambda totals: (totals[0] / totals[1], totals[1]))
    .collect()
)

print(sorted(airport_precipitaion_bucket_sensitivity)[:4])

# COMMAND ----------


def find_threshold(buckets: dict) -> str:
    threshold = "No clear threshold"
    for rain_bucket in reversed(RAIN_BUCKETS):
        sensitivity, flights = buckets.get(rain_bucket, (0, 0))
        if flights < MIN_FLIGHTS:
            continue
        if sensitivity < THRESHOLD_POINTS:
            break
        threshold = rain_bucket
    return threshold


# Output: {airport: {rain bucket: (sensitivity, flights)}}
buckets_by_airport = {}
for (airport, rain_bucket), result in airport_precipitaion_bucket_sensitivity:
    if airport not in buckets_by_airport:
        buckets_by_airport[airport] = {}
    buckets_by_airport[airport][rain_bucket] = result

# Get t hresholds for each aiprot for visualization
thresholds = {
    airport: find_threshold(buckets) for airport, buckets in buckets_by_airport.items()
}

for airport, (sensitivity, rainy_flight_count) in airport_rain_sensitivity.collect():
    print(f"{airport}: {100 * sensitivity} points, threshold {thresholds[airport]}")
