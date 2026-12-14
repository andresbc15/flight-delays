# Weather and Flight Delays

**Group:** The-Flying-Delays
**Scope:** Calendar year 2025
**Final submission:** Dec 16, 2026

## Team Members

| Name | GitHub | Role |
|---|---|---|
| Alejandro Mancillas | DJ-Taco | Visualization / db analysis (FAA activity) |
| Andres Cojuangco | andresbc15 | Weather engineer / GitHub overseer |
| Daniel Patel | danielpatel2000 | Plane delays engineer (flights) |
| Alex Zeng-Yang | ahzengyang | Aircraft models engineer |
| Jung Hoon (John) An | junghoona | Airport engineer / db analysis |

## Problem Statement

We've all been there, sitting at the airport amidst inconvenient weather, just praying that our flight leaves on time. Sometimes our prayers are answered and we get home on schedule; other times we're not so lucky. But flight delays aren't really about luck. Many variables determine whether a flight is delayed: weather plays a huge role, but so can the aircraft type, the airport, or simply how many planes are operating at the same time. Using large, combined real-world data sources, we explore why flights are delayed and how delay patterns differ across these variables.

## Data Sources

### 1. Flight Delays (BTS Reporting Carrier On-Time Performance)
**URL:** https://www.transtats.bts.gov/DL_SelectFields.aspx?QO_fu146_anzr=b0-gvzr&gnoyr_VQ=FGJ
**Owner:** Daniel

**Description:** One row per flight, including origin and destination airports. 3.0 GB on disk, 7,001,619 records.

**Schema (key columns):**

| Column | Type | Description |
|---|---|---|
| FlightDate | Date | Scheduled flight date |
| Reporting_Airline | String | Two-character airline code |
| Flight_Number_Reporting_Airline | Int | Airline's flight number |
| Origin | String | Origin IATA code |
| Dest | String | Destination IATA code |
| CRSDepTime | Int | Scheduled departure time |
| DepDelay | Int | Minutes between scheduled and actual departure |
| DepDel15 | Boolean | Departure delayed more than 15 minutes |
| ArrDelay | Int | Minutes between scheduled and actual arrival |
| Cancelled | Boolean | Flight cancelled |
| Diverted | Boolean | Flight diverted |
| WeatherDelay | Float | Minutes of arrival delay due to extreme weather |
| Tail_Number | String | Aircraft identifier |

### 2. Weather (Open-Meteo Historical Weather API)
**URL:** https://open-meteo.com/en/docs/historical-weather-api
**Owner:** Andres

**Description:** One row per airport per hour for 2025, about 175,200–219,000 rows (20–25 airports × 8,760 hours), roughly 10–13 MB. Collected through the API (no key needed), one request per airport using its latitude/longitude from OurAirports. Each row is tagged with the airport's IATA code for joining to flights.

**Schema (key columns):**

| Column | Type | Description |
|---|---|---|
| time | str | Timestamp of the observation |
| temperature_2m (°C) | float64 | Air temperature 2 m above ground |
| precipitation (mm) | float64 | Total precipitation in the preceding hour |
| snowfall (cm) | float64 | Snowfall in the preceding hour |
| wind_speed_10m (km/h) | float64 | Wind speed 10 m above ground |
| cloud_cover (%) | int64 | Percentage of area covered by cloud |
| weather_code (wmo code) | int64 | Numeric code for weather conditions |

### 3. Airports (OurAirports)
**URL:** https://ourairports.com/data/ (`airports.csv`)
**Owner:** John

**Description:** One row per airport worldwide, 86,344 records, ~12.8 MB. Scoped to the top 20–25 busiest US airports in 2025 by passengers boarded ([BTS list](https://www.bts.gov/content/passengers-boarded-top-50-us-airports)). Loaded in Databricks from the source URL and saved to `gs://flying-delays/raw/airports`; cleaned output in `clean/airports`.

**Schema (key columns):**

| Column | Type | Description |
|---|---|---|
| id | int | OurAirports internal identifier |
| ident | str | ICAO code if available, otherwise a local code |
| type | str | Airport type |
| elevation_ft | float | Elevation in feet |
| name | str | Official airport name |
| latitude_deg | float | Latitude in decimal degrees |
| longitude_deg | float | Longitude in decimal degrees |
| iso_country | str | Two-character ISO country code |
| iso_region | str | Administrative subdivision code |

### 4. Aircraft (FAA Releasable Aircraft Database)
**URL:** https://www.faa.gov/licenses_certificates/aircraft_certification/aircraft_registry/releasable_aircraft_download (zip: https://registry.faa.gov/database/ReleasableAircraft.zip)
**Owner:** Alex

**Description:** Downloaded manually on Nov 5, 2026 (the site blocks automated downloads), unzipped, and uploaded `MASTER.txt`, `DEREG.txt` and `ACFTREF.txt` to `gs://flying-delays/raw/aircraft/`. The cleaned table joins current registrations (MASTER), past registrations (DEREG) and model details (ACFTREF): 689,618 rows, 46.4 MB, saved to `gs://flying-delays/clean/aircraft/aircrafts`. Owner names and addresses (PII) are dropped at ingestion.

**Grain:** one row per registration record (current or past) of a tail number. Rows for the same tail form a non-overlapping timeline, so each flight (tail + date) matches at most one row.

**Schema:**

| Column | Type | Description |
|---|---|---|
| n_number | string | Registration mark without the leading "N" (FAA format) |
| year | string (int) | Aircraft manufacture year |
| cancel_date | string (YYYYMMDD) | Date the registration ended; blank = still registered |
| code | string | FAA aircraft model code |
| mfr | string | Aircraft manufacturer |
| model | string | Aircraft model and series |
| type_acft | string (code) | Aircraft type (5 = fixed-wing multi-engine) |
| type_eng | string (code) | Engine type (2 = turboprop, 4 = turbojet, 5 = turbofan) |
| seats | string (int) | Maximum number of seats |
| weight | string (code) | Max takeoff weight class (CLASS 3 = 20,000 lb+) |
| prev_cancel_date | string (YYYYMMDD) | Start of the period: when the previous registration of this tail ended; blank = no earlier record |
| tail_number | string | "N" + n_number, matches BTS `Tail_Number` |

### 5. FAA Activity (FAA OPSNET Airport Operations)
**URL:** https://www.aspm.faa.gov/opsnet/sys/Airport.asp
**Owner:** Alejandro

**Description:** One row per airport per day for 2025, 29,887 records, 1.6 MB. Supplemental table giving total flights per airport per day, for context on delays. Downloaded and uploaded to `gs://flying-delays/raw/faa_activity/` by `get_and_upload.py`; cleaned output in `clean/faa_activity/airport_operations_2025`.

**Schema:**

| Column | Type | Description |
|---|---|---|
| date | str | Date (converted for joining) |
| airport | str | Airport code (e.g. SFO, ABQ) |
| total_nonlocal_flights | float | Non-local flights per day |
| total_local_flights | float | Local flights per day |
| total_flights | float | All flights per day |

## Join Plan

| # | Join | Left key | Right key | Relationship |
|---|---|---|---|---|
| 1 | Flights → Airports | Origin | iata_code | M:1 |
| 2 | Airports → Weather points | latitude, longitude | latitude, longitude | 1:1 |
| 3 | Weather → Weather points | latitude, longitude | latitude, longitude | M:1 |
| 4 | Flights → Airport weather | Origin, FlightDate | iata_code, date | M:1 |
| 5 | Flights → Aircraft | Tail_Number, FlightDate | tail_number, `prev_cancel_date < FlightDate ≤ cancel_date` | M:1 |
| 6 | Flights → FAA Activity | Origin, FlightDate | airport, date | M:1 |



## Notebooks and Run Order (HW3)

Run the scripts in numeric order, **01 → 15**, on the team's dedicated (non-Serverless) Databricks cluster. Steps 01–10 load the raw data into GCS and save pre-processed RDDs to `gs://flying-delays/clean/`. The analysis notebooks (11–15) only read those clean RDDs, so they can run in any order once 01–10 are done. All processing uses RDDs. GCP credentials come from Databricks Secrets via `config/gcp` (each notebook starts with `%run ../../config/gcp`).

### Load and pre-process (01–10)

| # | Script | What it does | Reads | Writes (`gs://flying-delays/…`) |
|---|---|---|---|---|
| 01 | `ingest/airports/01_ingest_airports.ipynb` | Downloads the OurAirports CSV and saves the raw rows | OurAirports (web) | `raw/airports/` |
| 02 | `transform/airports/02_transform_airports.ipynb` | Keeps the 25 study airports (busiest US airports in 2025) | `raw/airports/` | `clean/airports/` |
| 03 | `ingest/weather/03_ingest_weather.py` | Fetches 2025 hourly weather for each study airport from the Open-Meteo archive API | `clean/airports/`, Open-Meteo (web) | `raw/weather/` (one JSON per airport) |
| 04 | `transform/weather/04_transform_weather.py` | Flattens the JSON into one row per airport per hour (2025 only) | `raw/weather/*.json` | `clean/weather/` |
| 05 | `transform/combine/05_join_airport_and_weather.ipynb` | Joins the clean airports to their hourly weather and shows a lookup by airport (not saved) | `clean/airports/`, `clean/weather/` | — |
| 06 | `ingest/flights/06_flights_create_rdd.ipynb` | Loads the 12 monthly 2025 BTS on-time files, drops malformed rows and keeps the needed columns | `raw/delays/ontime_2025_*.csv` | `clean/delays/`, `clean/delays_columns.csv` |
| 07 | `ingest/aircraft/07_ingest_aircraft.ipynb` | Loads the FAA registry (`MASTER`, `DEREG`, `ACFTREF`), drops owner names and addresses, and saves keyed pair RDDs | `raw/aircraft/` | `clean/aircraft/master_pair`, `dereg_pair`, `ref_pair` |
| 08 | `transform/aircraft/08_transform_aircraft.ipynb` | Combines current and past registrations with model details, adds registration periods and the `N`-prefixed tail number used to join flights | `clean/aircraft/*_pair` | `clean/aircraft/aircrafts` |
| 09 | `ingest/faa_activity/09_ingest_raw_faa_activity.py` | Runs locally: downloads the FAA 2025 airport operations report (request in `faa_report_payload.txt`) and uploads it | FAA ASPM (web) | `raw/faa_activity/airport_operations_2025.xls` |
| 10 | `transform/faa_activity/10_transform_faa_activity.ipynb` | Parses the report into daily operations per airport | `raw/faa_activity/` | `clean/faa_activity/airport_operations_2025` |

### Analysis and visualization (11–15)

| # | Notebook | Question | What it does | Reads (`clean/…`) |
|---|---|---|---|---|
| 11 | `analysis/q1_carriers_routes/11_q1_carrier_route_delay.ipynb` | Which carriers, routes and airports have the most severe delays? | Computes delay rate, minutes late when delayed, 60+ minute delay rate and cancellation rate per carrier and route, and combines them into a severity rank. Charts the carriers, the 15 most severe routes and a monthly map of bad-outcome rates by airport. | `delays/`, `delays_columns.csv`, `airports/` |
| 12 | `analysis/q2_precipitation/12_q2_precipitation.py` | Which of the 25 airports are most sensitive to rain, and at what rain level do departure delays start to rise? | Compares each rainy departure with dry flights at the same airport, month and hour. Ranks airports by the extra delay and finds each airport's rain threshold. | `delays/`, `delays_columns.csv`, `weather/`, `airports/` |
| 13 | `analysis/q3_aircraft_age/13_q3_aircraft_analysis.ipynb` | Do older aircraft have more delays? | Joins flights to the aircraft registry by tail number and compares delay rates by aircraft age group, model family and airline. | `delays/`, `aircraft/aircrafts/`, `airports/` |
| 14 | `analysis/q4_weather_routes/14_q4_weather_sensitive_routes.ipynb` | Which routes are most affected by bad weather? | Looks up the weather at each flight's origin and destination, compares each route's late-arrival rate in bad vs. good weather, ranks the routes and charts the top 15. Also reports the team's origin-only definition for comparison. Saves the ranked routes to `gs://flying-delays/analysis/q4_weather_routes/`. | `delays/`, `delays_columns.csv`, `weather/` |
| 15 | `analysis/q5_root_cause/15_q5_root_cause.ipynb` | Does the delay come from the aircraft, the carrier or the weather? | Starts from a baseline (new aircraft, good weather, the carrier with the lowest airport-day-adjusted delay) and measures how much an old aircraft, bad weather or a worse carrier adds to the average departure delay. | `delays/`, `aircraft/master_pair`, `weather/`, `airports/` |

### Efficiency changes in the analysis notebooks

Each change is explained in a markdown cell next to the code. Details and timings are in the HW3 report.

| Notebook | Changes |
|---|---|
| 11 (Q1) | Filter and project early; `reduceByKey` instead of `groupByKey`; `cache()` reused RDDs; `takeOrdered` instead of a full sort; aggregate before joining |
| 12 (Q2) | Filter before the join; `reduceByKey` instead of `groupByKey`; `cache()` reused RDDs; removed debug actions; collect once and reuse |
| 13 (Q3) | Broadcast the airport codes; filter before the join; `reduceByKey` instead of `groupByKey`; `cache()` reused RDDs |
| 14 (Q4) | Broadcast the study airports; filter and project early; broadcast weather lookup instead of two shuffle joins (5.1× faster on the cluster); one `reduceByKey` instead of `reduceByKey` + `groupByKey`; `cache()`/`unpersist()` reused RDDs |
| 15 (Q5) | Broadcast a lookup dictionary (cell 10: ~30 s → ~8 s); filter to the 25 study airports |

## Requirements

Python packages (also listed in `requirements.txt`):

| Package | Used for |
|---|---|
| `pyspark` | RDD processing in every notebook (provided by the Databricks runtime; installs `py4j` with it) |
| `pandas` | Showing collected results as tables; parsing the airports CSV and the FAA report |
| `plotly` | Charts in the analysis notebooks (Q1–Q5) |
| `numpy` | Correlation between aircraft age and delay rate in Q3 (`np.corrcoef`) |
| `requests` | Downloading the Open-Meteo weather and the FAA report |
| `google-cloud-storage` | Reading and uploading files in the GCS bucket outside Spark |
| `google-auth` | Service-account credentials for GCS (`config/gcp`) |
| `python-dotenv` | Loading the local `.env` key for the FAA ingest script (09) |
| `lxml` | Parsing the FAA report with `pd.read_html` |

---

## Repository Structure

```
flight-delays/
├── .git/
├── analysis/                                # One notebook per analysis question; each reads only clean data, so they run independently
│   ├── q1_carriers_routes/
│   │   └── 11_q1_carrier_route_delay.ipynb
│   ├── q2_precipitation/
│   │   └── 12_q2_precipitation.py
│   ├── q3_aircraft_age/
│   │   └── 13_q3_aircraft_analysis.ipynb
│   ├── q4_weather_routes/
│   │   └── 14_q4_weather_sensitive_routes.ipynb
│   └── q5_root_cause/
│       └── 15_q5_root_cause.ipynb
├── config/                                  # Secrets stored in databricks are pulled here
│   ├── __init__.py
│   ├── gcp.py
│   └── utils.ipynb
├── ingest/                                  # Load and extract each data from each source into GCP
│   ├── aircraft/
│   │   └── 07_ingest_aircraft.ipynb
│   ├── airports/
│   │   └── 01_ingest_airports.ipynb
│   ├── faa_activity/
│   │   ├── 09_ingest_raw_faa_activity.py
│   │   └── faa_report_payload.txt           # Payload that will be used to send request for faa data
│   ├── flights/
│   │   └── 06_flights_create_rdd.ipynb
│   └── weather/
│       └── 03_ingest_weather.py
├── transform/                               # Transformation scripts using Databricks spark
│   ├── aircraft/
│   │   └── 08_transform_aircraft.ipynb
│   ├── airports/
│   │   └── 02_transform_airports.ipynb
│   ├── combine/
│   │   └── 05_join_airport_and_weather.ipynb
│   ├── faa_activity/
│   │   └── 10_transform_faa_activity.ipynb
│   └── weather/
│       └── 04_transform_weather.py
├── .gitignore
├── README.md
├── requirements.lock.txt
└── requirements.txt
```
---
