"""Pure-Python data quality rules, normalizers, and deterministic key helpers.

Every rule here mirrors the PySpark expressions in `silver_spark.py` and the
Microsoft Fabric Silver notebook (`02_silver_transform_dq.ipynb`), allowing
fast local unit testing without requiring a local JVM.
"""

from __future__ import annotations

import hashlib
import math
import re
from datetime import date
from typing import Any

from airline_fabric.config import DataQualityThresholds

IATA_REGEX = re.compile(r"^[A-Z]{3}$")

REQUIRED_BTS_COLUMNS: tuple[str, ...] = (
    "FlightDate",
    "Reporting_Airline",
    "Tail_Number",
    "Flight_Number_Reporting_Airline",
    "Origin",
    "Dest",
    "CRSDepTime",
    "DepTime",
    "DepDelay",
    "ArrTime",
    "ArrDelay",
    "Cancelled",
    "CancellationCode",
    "Diverted",
    "CRSElapsedTime",
    "ActualElapsedTime",
    "AirTime",
    "Distance",
    "CarrierDelay",
    "WeatherDelay",
    "NASDelay",
    "SecurityDelay",
    "LateAircraftDelay",
)


def normalize_hhmm(raw_time: str | None) -> str | None:
    """Normalize BTS HHMM timestamps (including '2400' -> '0000' and 1-3 digit strings)."""
    if raw_time is None:
        return None
    cleaned = str(raw_time).strip()
    if not cleaned:
        return None
    if "." in cleaned:
        try:
            cleaned = str(int(float(cleaned)))
        except ValueError:
            return None
    if not cleaned.isdigit():
        return None
    padded = cleaned.zfill(4)
    if len(padded) != 4:
        return None
    if padded == "2400":
        return "0000"
    hour = int(padded[:2])
    minute = int(padded[2:])
    if not (0 <= hour <= 23 and 0 <= minute <= 59):
        return None
    return padded


def parse_bts_int(raw_val: str | int | float | None) -> int | None:
    """Parse BTS decimal-formatted integer strings (e.g. '-9.00', '2133.00')."""
    if raw_val is None:
        return None
    if isinstance(raw_val, bool):
        return None
    if isinstance(raw_val, int):
        return raw_val
    cleaned = str(raw_val).strip()
    if not cleaned:
        return None
    try:
        numeric = float(cleaned)
    except ValueError:
        return None
    if math.isnan(numeric) or math.isinf(numeric):
        return None
    return int(round(numeric))


def parse_bts_bool(raw_val: str | int | float | bool | None) -> bool | None:
    """Parse BTS boolean flags encoded as '0.00'/'1.00', '0'/'1', or bool."""
    if isinstance(raw_val, bool):
        return raw_val
    parsed = parse_bts_int(raw_val)
    if parsed == 0:
        return False
    if parsed == 1:
        return True
    return None


def dep_time_bucket(hour: int | None) -> str:
    """Map scheduled departure hour (0..23) into operational time-of-day buckets."""
    if hour is None or not (0 <= hour <= 23):
        return "Unknown"
    if 5 <= hour <= 8:
        return "Early Morning"
    if 9 <= hour <= 11:
        return "Morning"
    if 12 <= hour <= 16:
        return "Afternoon"
    if 17 <= hour <= 20:
        return "Evening"
    return "Late Night"


def compute_deterministic_sk(*parts: Any) -> str:
    """Generate a SHA-256 hex key matching Spark `sha2(concat_ws('|', ...), 256)`."""
    normalized = "|".join("" if p is None else str(p).strip() for p in parts)
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


def compute_flight_sk(
    flight_date: str,
    airline_code: str,
    flight_number: str,
    origin: str,
    dest: str,
    crs_dep_time_hhmm: str,
) -> str:
    """Deterministic surrogate key for the verified BTS composite natural key."""
    return compute_deterministic_sk(
        flight_date,
        airline_code.strip().upper(),
        flight_number.strip(),
        origin.strip().upper(),
        dest.strip().upper(),
        crs_dep_time_hhmm,
    )


def evaluate_flight_row(
    row: dict[str, Any],
    dq: DataQualityThresholds,
) -> tuple[dict[str, Any] | None, list[str]]:
    """Validate and standardize a single raw BTS flight row.

    Returns `(cleaned_record, [])` if valid, or `(None, rejection_reasons)` if quarantined.
    """
    reasons: list[str] = []

    raw_date = (row.get("FlightDate") or "").strip()
    parsed_date: date | None = None
    if not raw_date:
        reasons.append("NULL_FLIGHT_DATE")
    else:
        try:
            parsed_date = date.fromisoformat(raw_date)
        except ValueError:
            reasons.append("INVALID_FLIGHT_DATE")

    airline = (row.get("Reporting_Airline") or "").strip().upper()
    if not airline:
        reasons.append("NULL_AIRLINE")

    flight_number = (row.get("Flight_Number_Reporting_Airline") or "").strip()
    if not flight_number:
        reasons.append("NULL_FLIGHT_NUMBER")

    origin = (row.get("Origin") or "").strip().upper()
    if not origin or not IATA_REGEX.match(origin):
        reasons.append("INVALID_ORIGIN_IATA")

    dest = (row.get("Dest") or "").strip().upper()
    if not dest or not IATA_REGEX.match(dest):
        reasons.append("INVALID_DEST_IATA")

    if origin and dest and origin == dest:
        reasons.append("ORIGIN_EQUALS_DEST")

    crs_dep_hhmm = normalize_hhmm(row.get("CRSDepTime"))
    if crs_dep_hhmm is None:
        reasons.append("INVALID_CRS_DEP_TIME")

    is_cancelled = parse_bts_bool(row.get("Cancelled"))
    if is_cancelled is None:
        reasons.append("INVALID_CANCELLED_FLAG")

    is_diverted = parse_bts_bool(row.get("Diverted"))
    if is_diverted is None:
        reasons.append("INVALID_DIVERTED_FLAG")

    distance = parse_bts_int(row.get("Distance"))
    if distance is None or not (
        dq.min_flight_distance_miles <= distance <= dq.max_flight_distance_miles
    ):
        reasons.append("INVALID_DISTANCE")

    cancel_code_raw = (row.get("CancellationCode") or "").strip().upper()
    if is_cancelled is True:
        if cancel_code_raw not in dq.valid_cancellation_codes:
            reasons.append("INVALID_CANCELLATION_CODE")
        cancel_code = cancel_code_raw
    else:
        cancel_code = "NONE"

    arr_delay = parse_bts_int(row.get("ArrDelay"))
    dep_delay = parse_bts_int(row.get("DepDelay"))
    # Step 1 empirical rule: ArrDelay is legitimately NULL only when Cancelled or Diverted
    if is_cancelled is False and is_diverted is False and arr_delay is None:
        reasons.append("NULL_ARR_DELAY_ON_COMPLETED_FLIGHT")

    if reasons:
        return None, reasons

    assert parsed_date is not None
    assert crs_dep_hhmm is not None
    assert is_cancelled is not None
    assert is_diverted is not None
    assert distance is not None

    sched_hour = int(crs_dep_hhmm[:2])
    flight_sk = compute_flight_sk(
        parsed_date.isoformat(),
        airline,
        flight_number,
        origin,
        dest,
        crs_dep_hhmm,
    )
    cleaned = {
        "flight_sk": flight_sk,
        "flight_date": parsed_date.isoformat(),
        "flight_year_month": parsed_date.strftime("%Y-%m"),
        "airline_code": airline,
        "tail_number": (row.get("Tail_Number") or "").strip().upper() or None,
        "flight_number": flight_number,
        "origin_airport_code": origin,
        "dest_airport_code": dest,
        "scheduled_dep_hhmm": crs_dep_hhmm,
        "scheduled_dep_hour": sched_hour,
        "dep_time_bucket": dep_time_bucket(sched_hour),
        "actual_dep_hhmm": normalize_hhmm(row.get("DepTime")),
        "actual_arr_hhmm": normalize_hhmm(row.get("ArrTime")),
        "dep_delay_minutes": dep_delay,
        "arr_delay_minutes": arr_delay,
        "is_delayed_15": bool(
            arr_delay is not None and arr_delay >= dq.delay_threshold_minutes
        ),
        "is_cancelled": is_cancelled,
        "cancellation_code": cancel_code,
        "is_diverted": is_diverted,
        "scheduled_elapsed_minutes": parse_bts_int(row.get("CRSElapsedTime")),
        "actual_elapsed_minutes": parse_bts_int(row.get("ActualElapsedTime")),
        "air_time_minutes": parse_bts_int(row.get("AirTime")),
        "distance_miles": distance,
        "carrier_delay_min": parse_bts_int(row.get("CarrierDelay")),
        "weather_delay_min": parse_bts_int(row.get("WeatherDelay")),
        "nas_delay_min": parse_bts_int(row.get("NASDelay")),
        "security_delay_min": parse_bts_int(row.get("SecurityDelay")),
        "late_aircraft_delay_min": parse_bts_int(row.get("LateAircraftDelay")),
    }
    return cleaned, []


def check_quarantine_threshold(
    total_rows: int,
    quarantined_rows: int,
    max_quarantine_rate_pct: float,
) -> float:
    """Compute batch quarantine percentage and raise if it breaches the safety guardrail."""
    if total_rows <= 0:
        return 0.0
    rate_pct = round((quarantined_rows / total_rows) * 100.0, 4)
    if rate_pct > max_quarantine_rate_pct:
        raise ValueError(
            f"Data quality gate failed: quarantine rate {rate_pct:.2f}% "
            f"({quarantined_rows:,}/{total_rows:,}) exceeds threshold "
            f"{max_quarantine_rate_pct:.2f}%."
        )
    return rate_pct
