# Microsoft Fabric Deployment Guide

Follow these steps to bring the code and configurations from this GitHub repository into your Microsoft Fabric workspace.

---

## 1. One-Time Workspace Setup

1. Open [Microsoft Fabric](https://app.fabric.microsoft.com) and create a dedicated workspace: **`ws-airline-data-platform`**.
2. Assign a Fabric Trial or F-SKU capacity to the workspace.
3. *(Recommended)* Connect **Workspace Settings -> Git integration** directly to this GitHub repository (branch `main`, Git folder `/fabric`) so Fabric notebooks and pipelines stay version-controlled.
4. Create one Lakehouse in the workspace named **`lh_airline_platform`**.

---

## 2. Upload Configuration File

Upload `config/pipeline_config.json` into your Lakehouse at:
```text
lh_airline_platform/Files/config/pipeline_config.json
```
*(In Fabric Lakehouse UI: click `Files` -> `New subfolder` named `config` -> `Upload files` -> select `pipeline_config.json`.)*

---

## 3. Deploy Notebooks & Pipeline (Steps 2–5)

As each milestone notebook is added under `fabric/notebooks/`:
1. Import the `.ipynb` / `.py` notebook into **`ws-airline-data-platform`** (or sync via Fabric Git Integration).
2. Attach **`lh_airline_platform`** as the default Lakehouse on each notebook.
3. Import/configure the metadata-driven Data Pipeline using `fabric/pipelines/pl_airline_ingestion_config.json`.
4. Run the SQL view scripts under `sql/views/` against the **`lh_airline_platform` SQL Analytics Endpoint**.

---

## 4. Power BI Direct Lake Semantic Model

1. Open **`lh_airline_platform`** -> switch to **SQL Analytics Endpoint** -> click **New semantic model**.
2. Select all `gold_*` tables (`gold_fact_flight`, `gold_dim_date`, `gold_dim_airline`, `gold_dim_airport`, `gold_dim_cancellation_reason`, `gold_fact_airport_weather_daily`, `gold_fact_live_airspace_snapshot`).
3. Configure star-schema relationships (with `dest_airport_key -> gold_dim_airport.airport_key` set as inactive for `USERELATIONSHIP` DAX measures).
4. Build the dashboard in Power BI Desktop (connected to the Direct Lake semantic model), save as **`.pbip`** inside `powerbi/`, and commit the `.pbip` definition + high-resolution screenshots to GitHub.
