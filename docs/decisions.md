# Architecture Decision Records (ADRs)

Concise records explaining the engineering trade-offs behind this platform.

---

## ADR-001: Pure Fabric Lakehouse + Direct Lake over Separate Lakehouse + Warehouse Copy

* **Status:** Accepted
* **Context:** Microsoft Fabric offers both Lakehouse (Spark + Delta + SQL Analytics Endpoint) and Warehouse (T-SQL engine) on top of OneLake.
* **Decision:** Implement Bronze, Silver, and Gold Star Schema inside a **Fabric Lakehouse** using Delta tables with V-Order, expose analytical views through the **SQL Analytics Endpoint**, and serve Power BI using **Direct Lake** mode.
* **Alternatives Considered:**
  * *Lakehouse Bronze/Silver -> copy into Fabric Warehouse Gold:* Adds unnecessary data movement and compute cost when PySpark already builds the Gold Star Schema in Delta.
  * *Power BI Import Mode:* Duplicates data into memory on a refresh schedule and limits scalability on multi-million-row flight tables.
* **Consequences:** Single source of truth in OneLake, lower CU consumption, near-real-time BI framing updates, and full T-SQL read support via the SQL Analytics Endpoint.

---

## ADR-002: JSON Configuration over YAML

* **Status:** Accepted
* **Context:** Both Python notebooks and Fabric Data Factory pipelines need shared parameterized configuration (source URLs, table names, quality thresholds).
* **Decision:** Store configuration in `config/pipeline_config.json`.
* **Alternatives Considered:** YAML (`pipeline_config.yaml`).
* **Consequences:** Native compatibility with Fabric Data Factory `Lookup` activities (which natively parse JSON, not YAML) and zero third-party Python dependencies (`json` is in the Python standard library).

---

## ADR-003: Multi-Source Hybrid Ingestion (BTS Batch + OurAirports + Open-Meteo + OpenSky APIs)

* **Status:** Accepted
* **Context:** Single static Kaggle CSV projects fail to demonstrate realistic incremental loading, API ingestion, or cross-domain joins.
* **Decision:** Combine monthly official **BTS On-Time Performance** files with **OurAirports** reference data, **Open-Meteo** historical weather API, and **OpenSky Network** live ADS-B flight telemetry API.
* **Consequences:** Demonstrates both high-volume batch incremental ELT and live REST API ingestion, while enabling high-value business questions (e.g., severe weather impact on hub delays and live airspace monitoring).

---

## ADR-004: Deterministic SHA-256 Surrogate Keys in PySpark

* **Status:** Accepted
* **Context:** Dimensional tables and fact tables need stable surrogate keys across incremental Delta `MERGE` runs.
* **Decision:** Compute surrogate keys deterministically using `SHA-256` over normalized business keys instead of Spark's `monotonically_increasing_id()`.
* **Consequences:** Guarantees idempotent re-runs, eliminates stateful sequence lookups in Spark, and prevents broken foreign-key joins when partitions shift.

---

## ADR-005: Defer Machine Learning Until Core Platform MVP Is Production-Hardened

* **Status:** Accepted
* **Context:** Building a delay-prediction ML model before data quality, incremental merges, CI testing, and Direct Lake BI are rock-solid dilutes engineering depth.
* **Decision:** Focus v1 strictly on end-to-end Data Engineering reliability (Medallion, DQ quarantine, idempotent MERGE, CI tests, Direct Lake BI). Treat flight-delay ML as a clean v2 consumer of `gold_fact_flight` + `gold_fact_airport_weather_daily`.
* **Consequences:** Faster delivery of a high-signal, production-grade data engineering portfolio project.
