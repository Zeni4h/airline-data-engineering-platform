# Data Quality, Quarantine & Idempotency

## 1. Validation Rules (Bronze -> Silver Gate)

Every batch of raw flight records is evaluated against explicit, unit-tested rules before entering `silver_flights`:

| Category | Rule | Action on Failure |
| :--- | :--- | :--- |
| **Schema** | Required source columns exist with parseable types | Fail pipeline fast (schema drift protection) |
| **Completeness** | `FlightDate`, `Reporting_Airline`, `Origin`, `Dest`, `CRSDepTime` are non-null | Route row to `silver_flights_quarantine` |
| **Format** | `Origin` and `Dest` are valid 3-character uppercase IATA codes (`^[A-Z]{3}$`) | Route row to `silver_flights_quarantine` |
| **Domain** | `Origin != Dest`; `Distance` between `1` and `12000` miles | Route row to `silver_flights_quarantine` |
| **Logical** | If `Cancelled == 1`, `CancellationCode` must be in `('A','B','C','D')` | Flag / Quarantine |
| **Uniqueness** | Duplicate composite natural keys within the same batch | Keep latest `_ingestion_ts` via `ROW_NUMBER()` window, log duplicate count in audit table |

### Quarantine Threshold Guardrail
If the percentage of quarantined records in a batch exceeds `data_quality.max_quarantine_rate_pct` (default **5.0%**) in `config/pipeline_config.json`, the Silver notebook raises an error and stops downstream Gold processing so corrupted upstream feeds never pollute Power BI dashboards.

---

## 2. Quarantine Table Schema (`silver_flights_quarantine`)

Invalid rows are never silently dropped. They are appended to `silver_flights_quarantine` with:
* All original Bronze columns
* `_rejection_reasons` (`ARRAY<STRING>` — e.g., `["NULL_FLIGHT_DATE", "INVALID_ORIGIN_CODE"]`)
* `_batch_id` (`STRING`)
* `_quarantined_ts` (`TIMESTAMP`)

---

## 3. Incremental Processing & Idempotency Proof

* **How new/changed records are detected:**
  * Bronze tracks `_batch_id` and `_source_file` in `bronze_pipeline_audit`.
  * Silver reads only unprocessed batches (or a parameterized `year`/`month` window) and executes a **Delta Lake `MERGE`** keyed on `flight_sk`.
* **What happens if a pipeline runs twice on the exact same month?**
  * `WHEN MATCHED` updates only if the payload hash changed (`_row_hash`), otherwise performs no duplicate insert.
  * `WHEN NOT MATCHED` inserts genuinely new records.
* **Verification Test (performed in Step 3):**
  1. Load `2024-10` -> record count = $N_1$
  2. Load `2024-11` -> record count = $N_1 + N_2$
  3. Re-run `2024-11` -> record count remains exactly $N_1 + N_2$ (0 duplicates).
