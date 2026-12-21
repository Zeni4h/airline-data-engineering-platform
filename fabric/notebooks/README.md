# Fabric Notebooks

This folder will store the Microsoft Fabric PySpark notebooks built in Steps 2–4:

1. `01_bronze_ingestion.ipynb` — Parameterized ingestion of BTS monthly ZIP/CSV files, OurAirports CSV, Open-Meteo historical weather JSON, and OpenSky live ADS-B snapshots into Bronze Delta tables + `bronze_pipeline_audit`.
2. `02_silver_transform_dq.ipynb` — Schema validation, standardization, quarantine routing (`silver_flights_quarantine`), deduplication, and idempotent Delta `MERGE` into Silver tables.
3. `03_gold_star_schema.ipynb` — Builds Gold dimensions (`dim_date`, `dim_airline`, `dim_airport` SCD2, `dim_cancellation_reason`) and Gold fact tables with V-Order optimization for Power BI Direct Lake.
4. `04_opensky_live_ingestion.ipynb` — Lightweight scheduled notebook polling OpenSky Network REST API for live Central Europe / US airspace snapshots.
