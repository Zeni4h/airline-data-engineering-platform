# Airline Data Engineering Platform (Microsoft Fabric)

An end-to-end **Microsoft Fabric Lakehouse & Direct Lake** data platform that ingests real-world flight operations, airport reference metadata, historical airport weather, and live ADS-B airspace telemetry into a Delta Lake Medallion architecture (`Bronze -> Silver -> Gold Star Schema`) for Power BI analytics.

---

## Why This Architecture?

Instead of loading a single static CSV, this platform demonstrates production data engineering patterns on **Microsoft Fabric**:

* **Pure Lakehouse + Direct Lake (Zero Data Duplication):** Single OneLake Delta storage layer from Bronze to Gold Star Schema, exposed via the **SQL Analytics Endpoint** and queried in **Power BI Direct Lake** mode.
* **Multi-Source Ingestion (Batch + Live REST APIs):**
  * **U.S. BTS On-Time Performance** — monthly pre-zipped operational flight files (millions of rows, granular delay causes, cancellation codes).
  * **OurAirports** — daily-updated global airport reference dataset (IATA/ICAO, coordinates, elevation, country).
  * **Open-Meteo Historical Weather API** — free REST API enriching major hub airports with daily temperature, precipitation, snowfall, and wind speed.
  * **OpenSky Network Live REST API** — real-time ADS-B aircraft state vectors (altitude, velocity, callsign, coordinates) for near-real-time airspace snapshots.
* **Data Quality & Quarantine Routing:** Explicit schema, completeness, domain, and referential integrity checks route bad rows to `silver_flights_quarantine` with `rejection_reason` rather than silently dropping or crashing pipelines.
* **Idempotent Incremental `MERGE`:** Watermark-driven Delta `MERGE` with deterministic hash surrogate keys (`SHA-256`) ensures safe re-runs with zero duplicate records.
* **Software Engineering Discipline:** Modular Python/PySpark package (`src/`), automated `pytest` + `ruff` CI via GitHub Actions, JSON metadata-driven Fabric pipelines, and Architecture Decision Records (`docs/decisions.md`).

---

## System Architecture

```mermaid
flowchart LR
    subgraph Sources["Real-World Data Sources"]
        BTS["U.S. BTS Monthly ZIP/CSV<br/>(Batch Flight Operations)"]
        AIR["OurAirports CSV<br/>(Airport Reference)"]
        WX["Open-Meteo REST API<br/>(Airport Daily Weather)"]
        LIVE["OpenSky Network API<br/>(Live ADS-B Telemetry)"]
    end

    subgraph Fabric["Microsoft Fabric Lakehouse (OneLake + Delta Lake)"]
        ING["Fabric Data Pipeline<br/>(Metadata-Driven ForEach)"]
        RAW["Files/raw/<br/>Landing Zone"]
        BRZ["Bronze Layer<br/>Immutable Delta + Audit Columns"]
        DQ{"Data Quality<br/>Validation"}
        QRN["Silver Quarantine<br/>(Rejected Rows + Reason)"]
        SLV["Silver Layer<br/>Cleaned, Deduped, MERGE"]
        GLD["Gold Layer (Star Schema)<br/>Facts + Dimensions (V-Order)"]
        SQL["SQL Analytics Endpoint<br/>(Analytical Views)"]
    end

    subgraph Serving["Analytics & BI"]
        PBI["Power BI Semantic Model<br/>(Direct Lake Mode)"]
        DASH["Executive & Ops Dashboard"]
    end

    BTS & AIR & WX & LIVE --> ING --> RAW --> BRZ --> DQ
    DQ -- "Invalid" --> QRN
    DQ -- "Valid" --> SLV --> GLD --> SQL --> PBI --> DASH
```

---

## Gold Star Schema

```mermaid
erDiagram
    gold_dim_date ||--o{ gold_fact_flight : "flight_date_key"
    gold_dim_airline ||--o{ gold_fact_flight : "airline_key"
    gold_dim_airport ||--o{ gold_fact_flight : "origin_airport_key (active)"
    gold_dim_airport ||--o{ gold_fact_flight : "dest_airport_key (role-playing)"
    gold_dim_cancellation_reason ||--o{ gold_fact_flight : "cancellation_key"
    gold_dim_date ||--o{ gold_fact_airport_weather_daily : "weather_date_key"
    gold_dim_airport ||--o{ gold_fact_airport_weather_daily : "airport_key"
```

* **Fact Grain (`gold_fact_flight`):** One row per scheduled commercial flight occurrence (`flight_date + marketing_airline + flight_number + origin_airport + dest_airport + scheduled_dep_time`).
* **Role-Playing Dimension:** `gold_dim_airport` serves both origin and destination airports (handled via SQL views on the SQL Analytics Endpoint and `USERELATIONSHIP` in Power BI DAX).
* **Deterministic Surrogate Keys:** Generated via `SHA-256` hash of business keys so incremental reruns stay 100% idempotent.

---

## Repository Structure

```text
AirlineDataFabric/
├── .github/workflows/ci.yml        # Automated Ruff lint + Pytest CI (incl. PySpark tests)
├── config/pipeline_config.json     # Parameterized sources, table names, and DQ thresholds
├── docs/
│   ├── architecture.md             # End-to-end Fabric Lakehouse & OneLake architecture
│   ├── data_dictionary.md          # Empirical schemas, null rates & edge cases across all 4 sources
│   ├── data_model.md               # Star schema specification, grain, SCD & key strategy
│   ├── data_quality.md             # Quality rules, quarantine routing, idempotency tests
│   ├── decisions.md                # Architecture Decision Records (ADRs)
│   └── fabric_deployment_guide.md  # Step-by-step guide to deploy items into Fabric
├── fabric/
│   ├── notebooks/                  # Fabric-ready PySpark notebooks (Bronze / Silver / Gold)
│   └── pipelines/                  # Metadata-driven Fabric Data Factory pipeline templates
├── powerbi/                        # Power BI Direct Lake (.pbip) model & dashboard docs
├── scripts/
│   └── explore_sources.py          # Step 1: live API & dataset exploration + schema profiler
├── sql/
│   ├── views/                      # SQL Analytics Endpoint views (role-playing & KPI views)
│   └── analytics/                  # Analytical validation & business question queries
├── src/airline_fabric/             # Reusable Python/PySpark modules (config, transforms, DQ)
└── tests/                          # Unit & data-quality tests runnable via pytest
```

---

## Project Roadmap & Progress

- [x] **Step 0 — Repository & Architecture Setup:** Clean Lakehouse + Direct Lake design, JSON config, ADRs, CI pipeline.
- [x] **Step 1 — Live Data Exploration & Schema Contract:** Profiled BTS `2024-10` (615,497 rows, 0 natural-key duplicates), OurAirports (86,585 rows), Open-Meteo API, and OpenSky Live ADS-B (98 live Central Europe aircraft) in [docs/data_dictionary.md](docs/data_dictionary.md).
- [x] **Step 2 — Ingestion & Bronze Layer:** Reusable Python ingestion & audit modules (`src/airline_fabric/ingestion/`), Fabric Bronze notebook ([01_bronze_ingestion.ipynb](fabric/notebooks/01_bronze_ingestion.ipynb)), and Live OpenSky ADS-B notebook ([04_opensky_live_ingestion.ipynb](fabric/notebooks/04_opensky_live_ingestion.ipynb)).
- [x] **Step 3 — Silver Layer, Data Quality & Incremental `MERGE`:** DQ rules & quarantine routing (`src/airline_fabric/quality/rules.py`), PySpark Silver module (`src/airline_fabric/transformations/silver_spark.py`), Fabric Silver notebook ([02_silver_transform_dq.ipynb](fabric/notebooks/02_silver_transform_dq.ipynb)), and pure-Python + PySpark CI tests.
- [ ] **Step 4 — Gold Star Schema & SQL Analytics Views:** Dimensional tables, fact tables, V-Order optimization, and SQL views.
- [ ] **Step 5 — Power BI Direct Lake Dashboard & Demo Assets:** `.pbip` semantic model, executive dashboard, and Fabric lineage screenshots.

---

## Quick Start (Local Development)

```bash
# 1. Inspect live data sources & generate schema profile (Step 1)
python scripts/explore_sources.py

# 2. Run unit tests locally (PowerShell)
$env:PYTHONPATH="src"; python -m unittest discover -s tests -v

# Or with pytest (uses pythonpath = ["src"] from pyproject.toml)
pytest -v
```

For deploying notebooks, pipelines, and Direct Lake reports to Microsoft Fabric, see [docs/fabric_deployment_guide.md](docs/fabric_deployment_guide.md).
