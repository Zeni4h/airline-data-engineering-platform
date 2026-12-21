# Dimensional Data Model (Gold Layer)

## 1. Star Schema Overview

The Gold layer implements a Kimball Star Schema directly on Delta Lake tables in OneLake (with Fabric V-Order enabled for Power BI Direct Lake).

### Fact Tables

#### `gold_fact_flight`
* **Grain:** One row per scheduled commercial flight occurrence, uniquely identified by the composite natural key:
  `(flight_date, marketing_airline_code, flight_number, origin_airport_code, dest_airport_code, scheduled_dep_time_hhmm)`.
* **Partitioning:** Partitioned by `flight_year_month` (`YYYY-MM`) to accelerate incremental `MERGE` and monthly BI filters.
* **Key Columns:**
  * `flight_sk` (`STRING`, deterministic `SHA-256` of natural key)
  * `flight_date_key` (`INT`, `YYYYMMDD` FK -> `gold_dim_date`)
  * `airline_key` (`STRING`, FK -> `gold_dim_airline`)
  * `origin_airport_key` (`STRING`, FK -> `gold_dim_airport`)
  * `dest_airport_key` (`STRING`, FK -> `gold_dim_airport` — role-playing)
  * `cancellation_key` (`STRING`, FK -> `gold_dim_cancellation_reason`)
  * `flight_number` (`STRING`), `tail_number` (`STRING`)
  * `scheduled_dep_hour` (`INT`), `dep_time_bucket` (`STRING`: `Early Morning`, `Morning`, `Afternoon`, `Evening`, `Late Night`)
  * `dep_delay_minutes` (`INT`), `arr_delay_minutes` (`INT`)
  * `is_delayed_15` (`BOOLEAN`), `is_cancelled` (`BOOLEAN`), `is_diverted` (`BOOLEAN`)
  * `carrier_delay_min`, `weather_delay_min`, `nas_delay_min`, `security_delay_min`, `late_aircraft_delay_min` (`INT`)
  * `air_time_minutes` (`INT`), `distance_miles` (`INT`)

#### `gold_fact_airport_weather_daily`
* **Grain:** One row per `(airport_key, weather_date_key)` for top hub airports enriched via Open-Meteo.
* **Measures:** `temp_max_c`, `temp_min_c`, `precipitation_mm`, `snowfall_cm`, `wind_speed_max_kmh`, `weather_code`, `is_severe_weather`.

#### `gold_fact_live_airspace_snapshot`
* **Grain:** One row per `(icao24, snapshot_timestamp_utc)` captured from the OpenSky Network REST API.
* **Attributes & Measures:** `callsign`, `origin_country`, `latitude`, `longitude`, `baro_altitude_m`, `velocity_ms`, `true_track_deg`, `on_ground`, `region_name`.

---

## 2. Dimension Tables & SCD Strategy

| Dimension | Natural Key | Surrogate Key | SCD Type | Notes |
| :--- | :--- | :--- | :--- | :--- |
| `gold_dim_date` | `full_date` | `date_key` (`YYYYMMDD` int) | Static | Pre-generated calendar (year, quarter, month, day_of_week, is_weekend, season) |
| `gold_dim_airline` | `airline_code` (IATA) | `SHA-256(airline_code)` | SCD Type 1 | Airline code & standardized carrier name |
| `gold_dim_airport` | `iata_code` | `SHA-256(iata_code)` | SCD Type 2 | Tracks historical attribute changes (`effective_from`, `effective_to`, `is_current`) from OurAirports |
| `gold_dim_cancellation_reason` | `cancellation_code` | `SHA-256(code)` | Static | Maps `A`=Carrier, `B`=Weather, `C`=NAS, `D`=Security, `NONE`=Not Cancelled |

---

## 3. Handling Role-Playing `gold_dim_airport`

Because every flight has both an **Origin** and a **Destination** airport:
* **In SQL Analytics Endpoint (`sql/views/`):** Expose dedicated views `vw_dim_origin_airport` and `vw_dim_dest_airport` so ad-hoc SQL analysts never write ambiguous joins.
* **In Power BI Direct Lake:** Create an **active** relationship on `origin_airport_key -> gold_dim_airport.airport_key` and an **inactive** relationship on `dest_airport_key -> gold_dim_airport.airport_key`, activated in destination DAX measures via `USERELATIONSHIP(...)`.

---

## 4. Surrogate Key Strategy (Why SHA-256 instead of `monotonically_increasing_id()`)

In distributed Apache Spark jobs, `monotonically_increasing_id()` depends on partition layout and execution order, meaning re-running a pipeline can generate different IDs and break referential integrity or idempotency. Deterministic `SHA-256` keys over normalized business keys guarantee the same entity always gets the same surrogate key across incremental runs and environments.
