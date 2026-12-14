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



## Analysis Notebooks (HW3)

**Run order:** every script is numbered in the order to run it, `01` → `15`: airports (01–02) → weather (03–04, needs the clean airports) → airport–weather join (05) → flights (06) → aircraft (07–08) → FAA activity (09–10) → analyses Q1–Q5 (11–15). Each analysis notebook only reads pre-processed data from `gs://flying-delays/clean/`. All processing uses RDDs on the team's dedicated (non-Serverless) Databricks cluster; GCP credentials come from Databricks Secrets via `config/gcp` (each notebook starts with `%run ../../config/gcp`).

| Notebook | Question | Input (GCS) | Output (GCS) |
|---|---|---|---|
| `analysis/q4_weather_routes/14_q4_weather_sensitive_routes.ipynb` | Q4: Do weather delays affect some routes more than others? Joins each flight to measured weather at its origin (departure hour) and destination (arrival hour), compares each route's delay rate in bad vs. good weather, ranks routes and charts the top 15. Also reports the team's origin-only definition alongside, and how much destination weather adds. | `clean/delays/`, `clean/delays_columns.csv`, `clean/weather/` | `analysis/q4_weather_routes/` (CSV of ranked routes, both-ends and origin-only sensitivity) |

**Efficiency (Q4 notebook):** filtering and projecting early, broadcast variables (study airports and the weather lookup, replacing two shuffle joins: ~4× faster in testing), a single `reduceByKey` instead of `reduceByKey` + `groupByKey`, and `cache()`/`unpersist()` for reused RDDs. Each change is explained in a markdown cell next to the code, with before/after timings.

## Requirements

See `requirements.txt`.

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
│   ├── settings.py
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
