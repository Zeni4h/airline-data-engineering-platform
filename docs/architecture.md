# System Architecture — Microsoft Fabric Pure Lakehouse & Direct Lake

## 1. Design Philosophy

This platform uses a **single-storage OneLake Medallion Architecture** inside Microsoft Fabric (`lh_airline_platform`):

* **OneLake + Delta Lake throughout:** Bronze, Silver, and Gold live as managed Delta tables in the Fabric Lakehouse—no redundant physical copies into a separate Warehouse.
* **Hybrid Batch + Live API Ingestion:**
  * **Batch historical flights:** U.S. BTS Reporting Carrier On-Time Performance monthly ZIP/CSV drops.
  * **Reference metadata:** OurAirports daily CSV (`airports.csv`, `countries.csv`).
  * **Weather enrichment API:** Open-Meteo Historical Weather REST API (daily weather for top hub airports).
  * **Live telemetry API:** OpenSky Network REST API (`GET /states/all`) capturing near-real-time ADS-B aircraft positions.
* **Direct Lake Serving:** Power BI connects directly to Gold Delta Parquet files in OneLake via Direct Lake mode (combining Import-like speed with near-real-time freshness and zero scheduled dataset copies).

---

## 2. OneLake & Medallion Layout

| Layer | Location in `lh_airline_platform` | Format | Write Pattern | Responsibilities |
| :--- | :--- | :--- | :--- | :--- |
| **Raw Landing** | `Files/raw/<source>/<partition>/` | CSV / JSON / ZIP | Append by batch/date | Exact immutable source payload as received |
| **Bronze** | `Tables/bronze_*` | Delta Lake | Append with audit columns | Schema-preserving raw tables + `_ingestion_ts`, `_source_file`, `_batch_id` |
| **Silver** | `Tables/silver_*` & `silver_flights_quarantine` | Delta Lake | Incremental `MERGE` | Type casting, standardization, deduplication, DQ checks, quarantine routing |
| **Gold** | `Tables/gold_fact_*` & `gold_dim_*` | Delta Lake (V-Order) | Incremental `MERGE` / SCD | Star schema optimized for BI & SQL Analytics Endpoint views |
| **Serving** | SQL Analytics Endpoint + Power BI Direct Lake | T-SQL Views + TMDL | Read-only semantic layer | Role-playing views, DAX measures, interactive dashboards |

---

## 3. Orchestration Flow (Fabric Data Pipeline)

1. **Lookup** `Files/config/pipeline_config.json` (metadata-driven parameters).
2. **Ingest (Parallel):**
   * Monthly BTS flight files -> `Files/raw/bts_flights/year=YYYY/month=MM/`
   * OurAirports CSVs -> `Files/raw/ourairports/ingest_date=YYYY-MM-DD/`
   * Open-Meteo weather JSON -> `Files/raw/open_meteo_weather/year=YYYY/month=MM/`
   * OpenSky live snapshot JSON -> `Files/raw/opensky_live/dt=YYYY-MM-DD/`
3. **Bronze Notebook (`01_bronze_ingestion`)** — loads new landing files into Bronze Delta tables and writes an entry to `bronze_pipeline_audit`.
4. **Silver Notebook (`02_silver_transform_dq`)** — runs DQ validation, routes invalid records to `silver_flights_quarantine`, deduplicates, and executes idempotent `MERGE` into Silver Delta tables. Fails fast if quarantine rate exceeds `max_quarantine_rate_pct` (5%).
5. **Gold Notebook (`03_gold_star_schema`)** — updates dimensions (`dim_date`, `dim_airline`, `dim_airport`, `dim_cancellation_reason`) and incrementally merges `gold_fact_flight`, `gold_fact_airport_weather_daily`, and `gold_fact_live_airspace_snapshot`. Runs Delta `OPTIMIZE` (with V-Order enabled) on updated partitions.
6. **Semantic Model Framing** — triggers Direct Lake framing refresh so Power BI reflects latest Delta commits immediately.
