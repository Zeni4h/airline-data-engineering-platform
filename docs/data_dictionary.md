# Data Dictionary & Empirical Source Profile (Step 1)

All four data sources were profiled directly against live endpoints on **2026-12-21** using [`scripts/explore_sources.py`](../scripts/explore_sources.py) (`data/exploration_profile.json` + full scan of `2024-10` BTS archive).

---

## 1. U.S. BTS Reporting Carrier On-Time Performance (Batch Core)

* **Source URL Pattern:** `https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_{year}_{month}.zip`
* **Profiled Sample:** `2024-10` (`28.06 MB` ZIP -> `On_Time_Reporting_Carrier_On_Time_Performance_(1987_present)_2024_10.csv`)
* **Volume:** **615,497 rows**, **110 columns**, **15 reporting carriers** (`9E, AA, AS, B6, DL, F9, G4, HA, MQ, NK, OH, OO, UA, WN, YX`)
* **Verified Natural Key (0 duplicates across all 615,497 rows):**
  `(FlightDate, Reporting_Airline, Flight_Number_Reporting_Airline, Origin, Dest, CRSDepTime)`

### Core Columns Selected for Silver & Gold

| Source Column | Raw Format | Target Silver Type | Observed Nulls (`2024-10`) | Notes / Transformation Rule |
| :--- | :--- | :--- | ---: | :--- |
| `FlightDate` | `YYYY-MM-DD` | `DATE` | 0 | Required; partition key `YYYY-MM` derived from this |
| `Reporting_Airline` | 2-char IATA | `STRING` | 0 | Uppercase trimmed; joins to `gold_dim_airline` |
| `Tail_Number` | String | `STRING` | 2,321 (0.38%) | Nullable (often null when cancelled before aircraft assignment) |
| `Flight_Number_Reporting_Airline` | Numeric string | `STRING` | 0 | Preserved as string identifier (part of natural key) |
| `Origin` | 3-char IATA | `STRING` | 0 | Must match `^[A-Z]{3}$`; role-playing FK -> `gold_dim_airport` |
| `Dest` | 3-char IATA | `STRING` | 0 | Must match `^[A-Z]{3}$` and `Dest != Origin` |
| `CRSDepTime` | `HHMM` string | `STRING` / `INT` | 0 | Scheduled departure; normalize `2400` -> `0000` (29 rows affected) |
| `DepTime` | `HHMM` string | `STRING` | 6,197 (1.01%) | Null on most cancelled flights (87 cancelled flights pushed back) |
| `DepDelay` | Decimal string (`-9.00`) | `INT` | 6,202 (1.01%) | Cast `DOUBLE -> INT`; negative = early departure |
| `ArrTime` | `HHMM` string | `STRING` | 6,332 (1.03%) | Null on cancelled/diverted flights |
| `ArrDelay` | Decimal string (`-22.00`) | `INT` | 6,983 (1.13%) | Null on **exact** `Cancelled (6,284) + Diverted (699) = 6,983` rows |
| `Cancelled` | Decimal flag (`0.00`/`1.00`) | `BOOLEAN` | 0 | `CAST(DOUBLE) == 1.0` -> `true` (6,284 cancelled in `2024-10`) |
| `CancellationCode` | `A`/`B`/`C`/`D`/empty | `STRING` | 609,213 | Populated for 100% of cancelled rows (`A`: 676, `B`: 4,966, `C`: 640, `D`: 2); map empty -> `NONE` |
| `Diverted` | Decimal flag (`0.00`/`1.00`) | `BOOLEAN` | 0 | `CAST(DOUBLE) == 1.0` -> `true` (699 diverted in `2024-10`) |
| `CRSElapsedTime` | Decimal string | `INT` | 0 | Scheduled flight duration (minutes) |
| `ActualElapsedTime` | Decimal string | `INT` | 6,983 (1.13%) | Null on cancelled/diverted flights |
| `AirTime` | Decimal string | `INT` | 6,983 (1.13%) | Airborne time in minutes |
| `Distance` | Decimal string (`2133.00`) | `INT` | 0 | Great-circle distance in miles (`1..12000`) |
| `CarrierDelay` | Decimal string | `INT` | 535,154 (86.95%) | Populated only when `ArrDelay >= 15` (80,343 delayed flights); fill null -> `0` for non-cancelled flights or keep null |
| `WeatherDelay` | Decimal string | `INT` | 535,154 (86.95%) | Same BTS 15-minute reporting rule |
| `NASDelay` | Decimal string | `INT` | 535,154 (86.95%) | National Airspace System delay minutes |
| `SecurityDelay` | Decimal string | `INT` | 535,154 (86.95%) | Security delay minutes |
| `LateAircraftDelay` | Decimal string | `INT` | 535,154 (86.95%) | Propagated delay from late incoming aircraft |

### Empirical Quirks Discovered (Engineering Decisions)
1. **Trailing empty column (`column #110 == ""`):** Every BTS CSV row ends with a trailing comma, producing an unnamed 110th column. Bronze ingestion drops empty/unnamed trailing columns before writing Delta.
2. **Decimal-formatted integers (`"0.00"`, `"2133.00"`):** Direct `CAST(col AS INT)` fails on strings containing `.00`; Silver casts `CAST(CAST(col AS DOUBLE) AS INT)`.
3. **`2400` midnight timestamps (29 rows in `2024-10`):** BTS encodes midnight as `2400`. Silver normalizes `2400` -> `0000` before extracting `scheduled_dep_hour` (`0..23`) and `dep_time_bucket`.
4. **Domain-valid nulls vs. quality errors:** `ArrDelay`, `ActualElapsedTime`, and `AirTime` being `NULL` for cancelled/diverted flights is **expected operational behavior**, so DQ rules only require `ArrDelay IS NOT NULL` when `Cancelled == false AND Diverted == false`.

---

## 2. OurAirports Global Reference (`airports.csv`)

* **Source URL:** `https://davidmegginson.github.io/ourairports-data/airports.csv`
* **Profiled Volume:** **86,585 total rows**, **9,052 rows with 3-char IATA codes**, **95 U.S. large airports**, **4 Hungarian IATA airports** (`BUD`, `DEB`, `PEV`, `SOB`).
* **Selected Columns (19 raw columns):**
  `id`, `ident`, `type`, `name`, `latitude_deg`, `longitude_deg`, `elevation_ft`, `continent`, `iso_country`, `iso_region`, `municipality`, `scheduled_service`, `icao_code`, `iata_code`.
* **Silver Rule:** Filter to valid non-null 3-character `iata_code` (`^[A-Z]{3}$`), deduplicate by `iata_code` preferring `large_airport > medium_airport > small_airport` and `scheduled_service == 'yes'`, and maintain **SCD Type 2** history in `gold_dim_airport`.

---

## 3. Open-Meteo Historical Weather API (Daily Hub Enrichment)

* **Endpoint:** `https://archive-api.open-meteo.com/v1/archive` (free, no API key required)
* **Grain:** `(airport_iata_code, weather_date)` for top 30 U.S. hub airports by flight volume.
* **Verified Daily Fields:**
  * `time` (`DATE` -> `weather_date`)
  * `weather_code` (`INT`, WMO weather interpretation code)
  * `temperature_2m_max`, `temperature_2m_min` (`DOUBLE`, °C)
  * `precipitation_sum` (`DOUBLE`, mm)
  * `snowfall_sum` (`DOUBLE`, cm)
  * `wind_speed_10m_max` (`DOUBLE`, km/h)
* **Derived Gold Flag:** `is_severe_weather = (precipitation_sum >= 20.0) OR (snowfall_sum >= 2.0) OR (wind_speed_10m_max >= 50.0) OR (weather_code >= 65)`.

---

## 4. OpenSky Network Live ADS-B REST API (Real-Time Telemetry)

* **Endpoint:** `https://opensky-network.org/api/states/all`
* **Profiled Region:** `central_europe_hungary` (`lamin=45.5, lomin=15.5, lamax=49.0, lomax=23.5`) -> **98–99 live aircraft** per snapshot.
* **Grain:** `(icao24, snapshot_timestamp_utc)`
* **Schema (17 positional array fields mapped to named columns):**
  `icao24`, `callsign` (trimmed), `origin_country`, `time_position`, `last_contact`, `longitude`, `latitude`, `baro_altitude`, `on_ground`, `velocity`, `true_track`, `vertical_rate`, `sensors`, `geo_altitude`, `squawk`, `spi`, `position_source`.
* **Rate-Limit Handling:** Anonymous polling respects OpenSky daily credits; optional OAuth2 `client_credentials` token flow is supported via Fabric Key Vault / environment variables without storing secrets in Git.
