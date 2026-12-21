"""PySpark Silver layer transformations, DQ quarantine routing, and deduplication.

Requires PySpark at runtime (executed in Microsoft Fabric Spark and GitHub Actions CI).
"""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from airline_fabric.config import DataQualityThresholds
from airline_fabric.quality.rules import REQUIRED_BTS_COLUMNS


def validate_required_columns(df: DataFrame, required_columns: Sequence[str]) -> None:
    """Fail fast if upstream schema drift drops any required source column."""
    present = set(df.columns)
    missing = [c for c in required_columns if c not in present]
    if missing:
        raise ValueError(f"Schema validation failed — missing required columns: {missing}")


def _spark_normalize_hhmm(col_name: str) -> Column:
    """Spark SQL expression normalizing BTS HHMM strings (including '2400' -> '0000')."""
    trimmed = F.trim(F.col(col_name).cast("string"))
    digits_only = F.when(
        trimmed.rlike(r"^\d+(\.0+)?$"),
        F.regexp_replace(trimmed, r"\.0+$", ""),
    )
    padded = F.when(
        digits_only.isNotNull() & (F.length(digits_only) <= 4),
        F.lpad(digits_only, 4, "0"),
    )
    normalized = F.when(padded == F.lit("2400"), F.lit("0000")).otherwise(padded)
    hour = F.substring(normalized, 1, 2).cast("int")
    minute = F.substring(normalized, 3, 2).cast("int")
    return F.when(
        normalized.isNotNull() & hour.between(0, 23) & minute.between(0, 59),
        normalized,
    )


def _spark_bts_int(col_name: str) -> Column:
    """Safely cast BTS decimal-formatted integer strings ('-9.00', '2133.00') to INT."""
    cleaned = F.trim(F.col(col_name).cast("string"))
    return F.when(cleaned != "", F.round(cleaned.cast("double")).cast("int"))


def _spark_bts_bool(col_name: str) -> Column:
    """Safely cast BTS '0.00'/'1.00' flags to BOOLEAN."""
    as_int = _spark_bts_int(col_name)
    return F.when(as_int == 1, F.lit(True)).when(as_int == 0, F.lit(False))


def transform_bronze_flights_to_silver(
    df_bronze: DataFrame,
    dq: DataQualityThresholds,
    *,
    batch_id: str,
) -> tuple[DataFrame, DataFrame]:
    """Validate, standardize, quarantine, and deduplicate Bronze BTS flight rows.

    Returns `(df_silver_valid_deduped, df_quarantine)`.
    """
    validate_required_columns(df_bronze, REQUIRED_BTS_COLUMNS)

    iata_pattern = r"^[A-Z]{3}$"
    valid_cancel_codes = list(dq.valid_cancellation_codes)

    staged = (
        df_bronze.withColumn("_flight_date", F.to_date(F.trim(F.col("FlightDate")), "yyyy-MM-dd"))
        .withColumn("_airline_code", F.upper(F.trim(F.col("Reporting_Airline"))))
        .withColumn("_tail_number", F.nullif(F.upper(F.trim(F.col("Tail_Number"))), F.lit("")))
        .withColumn("_flight_number", F.trim(F.col("Flight_Number_Reporting_Airline")))
        .withColumn("_origin", F.upper(F.trim(F.col("Origin"))))
        .withColumn("_dest", F.upper(F.trim(F.col("Dest"))))
        .withColumn("_crs_dep_hhmm", _spark_normalize_hhmm("CRSDepTime"))
        .withColumn("_actual_dep_hhmm", _spark_normalize_hhmm("DepTime"))
        .withColumn("_actual_arr_hhmm", _spark_normalize_hhmm("ArrTime"))
        .withColumn("_dep_delay", _spark_bts_int("DepDelay"))
        .withColumn("_arr_delay", _spark_bts_int("ArrDelay"))
        .withColumn("_is_cancelled", _spark_bts_bool("Cancelled"))
        .withColumn("_is_diverted", _spark_bts_bool("Diverted"))
        .withColumn("_cancel_code_raw", F.upper(F.trim(F.col("CancellationCode"))))
        .withColumn("_distance", _spark_bts_int("Distance"))
        .withColumn("_sched_elapsed", _spark_bts_int("CRSElapsedTime"))
        .withColumn("_actual_elapsed", _spark_bts_int("ActualElapsedTime"))
        .withColumn("_air_time", _spark_bts_int("AirTime"))
        .withColumn("_carrier_delay", _spark_bts_int("CarrierDelay"))
        .withColumn("_weather_delay", _spark_bts_int("WeatherDelay"))
        .withColumn("_nas_delay", _spark_bts_int("NASDelay"))
        .withColumn("_security_delay", _spark_bts_int("SecurityDelay"))
        .withColumn("_late_aircraft_delay", _spark_bts_int("LateAircraftDelay"))
    )

    reasons_array = F.array_compact(
        F.array(
            F.when(F.col("_flight_date").isNull(), F.lit("INVALID_OR_NULL_FLIGHT_DATE")),
            F.when(
                F.col("_airline_code").isNull() | (F.col("_airline_code") == ""),
                F.lit("NULL_AIRLINE"),
            ),
            F.when(
                F.col("_flight_number").isNull() | (F.col("_flight_number") == ""),
                F.lit("NULL_FLIGHT_NUMBER"),
            ),
            F.when(
                F.col("_origin").isNull() | ~F.col("_origin").rlike(iata_pattern),
                F.lit("INVALID_ORIGIN_IATA"),
            ),
            F.when(
                F.col("_dest").isNull() | ~F.col("_dest").rlike(iata_pattern),
                F.lit("INVALID_DEST_IATA"),
            ),
            F.when(
                F.col("_origin").isNotNull() & (F.col("_origin") == F.col("_dest")),
                F.lit("ORIGIN_EQUALS_DEST"),
            ),
            F.when(F.col("_crs_dep_hhmm").isNull(), F.lit("INVALID_CRS_DEP_TIME")),
            F.when(F.col("_is_cancelled").isNull(), F.lit("INVALID_CANCELLED_FLAG")),
            F.when(F.col("_is_diverted").isNull(), F.lit("INVALID_DIVERTED_FLAG")),
            F.when(
                F.col("_distance").isNull()
                | ~F.col("_distance").between(
                    dq.min_flight_distance_miles, dq.max_flight_distance_miles
                ),
                F.lit("INVALID_DISTANCE"),
            ),
            F.when(
                (F.col("_is_cancelled") == F.lit(True))
                & ~F.col("_cancel_code_raw").isin(valid_cancel_codes),
                F.lit("INVALID_CANCELLATION_CODE"),
            ),
            F.when(
                (F.col("_is_cancelled") == F.lit(False))
                & (F.col("_is_diverted") == F.lit(False))
                & F.col("_arr_delay").isNull(),
                F.lit("NULL_ARR_DELAY_ON_COMPLETED_FLIGHT"),
            ),
        )
    )

    evaluated = staged.withColumn("_rejection_reasons", reasons_array)

    bronze_cols = df_bronze.columns
    df_quarantine = (
        evaluated.filter(F.size("_rejection_reasons") > 0)
        .select(
            *bronze_cols,
            F.col("_rejection_reasons"),
            F.lit(batch_id).alias("_silver_batch_id"),
            F.current_timestamp().alias("_quarantined_ts"),
        )
    )

    sched_hour = F.substring(F.col("_crs_dep_hhmm"), 1, 2).cast("int")
    time_bucket = (
        F.when(sched_hour.between(5, 8), F.lit("Early Morning"))
        .when(sched_hour.between(9, 11), F.lit("Morning"))
        .when(sched_hour.between(12, 16), F.lit("Afternoon"))
        .when(sched_hour.between(17, 20), F.lit("Evening"))
        .otherwise(F.lit("Late Night"))
    )

    valid_projected = (
        evaluated.filter(F.size("_rejection_reasons") == 0)
        .withColumn(
            "flight_sk",
            F.sha2(
                F.concat_ws(
                    "|",
                    F.date_format(F.col("_flight_date"), "yyyy-MM-dd"),
                    F.col("_airline_code"),
                    F.col("_flight_number"),
                    F.col("_origin"),
                    F.col("_dest"),
                    F.col("_crs_dep_hhmm"),
                ),
                256,
            ),
        )
        .select(
            F.col("flight_sk"),
            F.col("_flight_date").alias("flight_date"),
            F.date_format(F.col("_flight_date"), "yyyy-MM").alias("flight_year_month"),
            F.col("_airline_code").alias("airline_code"),
            F.col("_tail_number").alias("tail_number"),
            F.col("_flight_number").alias("flight_number"),
            F.col("_origin").alias("origin_airport_code"),
            F.col("_dest").alias("dest_airport_code"),
            F.col("_crs_dep_hhmm").alias("scheduled_dep_hhmm"),
            sched_hour.alias("scheduled_dep_hour"),
            time_bucket.alias("dep_time_bucket"),
            F.col("_actual_dep_hhmm").alias("actual_dep_hhmm"),
            F.col("_actual_arr_hhmm").alias("actual_arr_hhmm"),
            F.col("_dep_delay").alias("dep_delay_minutes"),
            F.col("_arr_delay").alias("arr_delay_minutes"),
            (
                F.col("_arr_delay").isNotNull()
                & (F.col("_arr_delay") >= F.lit(dq.delay_threshold_minutes))
            ).alias("is_delayed_15"),
            F.col("_is_cancelled").alias("is_cancelled"),
            F.when(F.col("_is_cancelled"), F.col("_cancel_code_raw"))
            .otherwise(F.lit("NONE"))
            .alias("cancellation_code"),
            F.col("_is_diverted").alias("is_diverted"),
            F.col("_sched_elapsed").alias("scheduled_elapsed_minutes"),
            F.col("_actual_elapsed").alias("actual_elapsed_minutes"),
            F.col("_air_time").alias("air_time_minutes"),
            F.col("_distance").alias("distance_miles"),
            F.col("_carrier_delay").alias("carrier_delay_min"),
            F.col("_weather_delay").alias("weather_delay_min"),
            F.col("_nas_delay").alias("nas_delay_min"),
            F.col("_security_delay").alias("security_delay_min"),
            F.col("_late_aircraft_delay").alias("late_aircraft_delay_min"),
            F.col("_ingestion_ts"),
            F.lit(batch_id).alias("_silver_batch_id"),
            F.current_timestamp().alias("_silver_processed_ts"),
        )
    )

    payload_cols = [
        "tail_number",
        "actual_dep_hhmm",
        "actual_arr_hhmm",
        "dep_delay_minutes",
        "arr_delay_minutes",
        "is_cancelled",
        "cancellation_code",
        "is_diverted",
        "actual_elapsed_minutes",
        "air_time_minutes",
        "distance_miles",
        "carrier_delay_min",
        "weather_delay_min",
        "nas_delay_min",
        "security_delay_min",
        "late_aircraft_delay_min",
    ]
    with_hash = valid_projected.withColumn(
        "_row_hash",
        F.sha2(F.concat_ws("|", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in payload_cols]), 256),
    )

    dedup_window = Window.partitionBy("flight_sk").orderBy(F.col("_ingestion_ts").desc_nulls_last())
    df_valid_deduped = (
        with_hash.withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
    return df_valid_deduped, df_quarantine


def transform_bronze_airports_to_silver(df_bronze: DataFrame, *, batch_id: str) -> DataFrame:
    """Clean and deduplicate OurAirports rows keyed on 3-character IATA code."""
    type_priority = (
        F.when(F.col("type") == "large_airport", F.lit(1))
        .when(F.col("type") == "medium_airport", F.lit(2))
        .when(F.col("type") == "small_airport", F.lit(3))
        .otherwise(F.lit(4))
    )
    sched_priority = F.when(F.lower(F.trim(F.col("scheduled_service"))) == "yes", F.lit(1)).otherwise(
        F.lit(2)
    )

    cleaned = (
        df_bronze.withColumn("iata_code", F.upper(F.trim(F.col("iata_code"))))
        .filter(F.col("iata_code").rlike(r"^[A-Z]{3}$"))
        .withColumn("_type_rank", type_priority)
        .withColumn("_sched_rank", sched_priority)
    )

    dedup_win = Window.partitionBy("iata_code").orderBy(
        F.col("_type_rank").asc(),
        F.col("_sched_rank").asc(),
        F.col("_ingestion_ts").desc_nulls_last(),
    )

    deduped = (
        cleaned.withColumn("_rn", F.row_number().over(dedup_win))
        .filter(F.col("_rn") == 1)
        .select(
            F.sha2(F.col("iata_code"), 256).alias("airport_sk"),
            F.col("iata_code"),
            F.nullif(F.upper(F.trim(F.col("icao_code"))), F.lit("")).alias("icao_code"),
            F.trim(F.col("name")).alias("airport_name"),
            F.trim(F.col("type")).alias("airport_type"),
            F.trim(F.col("municipality")).alias("city"),
            F.trim(F.col("iso_region")).alias("iso_region"),
            F.upper(F.trim(F.col("iso_country"))).alias("country_code"),
            F.upper(F.trim(F.col("continent"))).alias("continent"),
            F.col("latitude_deg").cast("double").alias("latitude"),
            F.col("longitude_deg").cast("double").alias("longitude"),
            F.col("elevation_ft").cast("int").alias("elevation_ft"),
            (F.lower(F.trim(F.col("scheduled_service"))) == "yes").alias("has_scheduled_service"),
            F.col("_ingestion_ts"),
            F.lit(batch_id).alias("_silver_batch_id"),
            F.current_timestamp().alias("_silver_processed_ts"),
        )
    )

    scd_cols = ["airport_name", "airport_type", "city", "iso_region", "country_code", "latitude", "longitude"]
    return deduped.withColumn(
        "_attr_hash",
        F.sha2(F.concat_ws("|", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in scd_cols]), 256),
    )


def transform_bronze_weather_to_silver(df_bronze: DataFrame, *, batch_id: str) -> DataFrame:
    """Clean, enrich with severe-weather flag, and deduplicate Open-Meteo daily records."""
    staged = (
        df_bronze.withColumn("airport_iata", F.upper(F.trim(F.col("airport_iata"))))
        .withColumn("weather_date", F.to_date(F.trim(F.col("weather_date")), "yyyy-MM-dd"))
        .filter(F.col("airport_iata").rlike(r"^[A-Z]{3}$") & F.col("weather_date").isNotNull())
        .withColumn(
            "weather_sk",
            F.sha2(
                F.concat_ws("|", F.col("airport_iata"), F.date_format(F.col("weather_date"), "yyyy-MM-dd")),
                256,
            ),
        )
    )

    dedup_win = Window.partitionBy("weather_sk").orderBy(F.col("_ingestion_ts").desc_nulls_last())
    return (
        staged.withColumn("_rn", F.row_number().over(dedup_win))
        .filter(F.col("_rn") == 1)
        .select(
            F.col("weather_sk"),
            F.col("airport_iata"),
            F.col("weather_date"),
            F.col("latitude").cast("double").alias("latitude"),
            F.col("longitude").cast("double").alias("longitude"),
            F.col("weather_code").cast("int").alias("weather_code"),
            F.col("temperature_2m_max").cast("double").alias("temp_max_c"),
            F.col("temperature_2m_min").cast("double").alias("temp_min_c"),
            F.col("precipitation_sum").cast("double").alias("precipitation_mm"),
            F.col("snowfall_sum").cast("double").alias("snowfall_cm"),
            F.col("wind_speed_10m_max").cast("double").alias("wind_speed_max_kmh"),
            (
                (F.coalesce(F.col("precipitation_sum").cast("double"), F.lit(0.0)) >= 20.0)
                | (F.coalesce(F.col("snowfall_sum").cast("double"), F.lit(0.0)) >= 2.0)
                | (F.coalesce(F.col("wind_speed_10m_max").cast("double"), F.lit(0.0)) >= 50.0)
                | (F.coalesce(F.col("weather_code").cast("int"), F.lit(0)) >= 65)
            ).alias("is_severe_weather"),
            F.col("_ingestion_ts"),
            F.lit(batch_id).alias("_silver_batch_id"),
            F.current_timestamp().alias("_silver_processed_ts"),
        )
    )


def transform_bronze_opensky_to_silver(df_bronze: DataFrame, *, batch_id: str) -> DataFrame:
    """Validate coordinates, enrich speed/altitude units, and deduplicate live ADS-B rows."""
    staged = (
        df_bronze.withColumn("icao24", F.lower(F.trim(F.col("icao24"))))
        .withColumn("callsign", F.nullif(F.upper(F.trim(F.col("callsign"))), F.lit("")))
        .filter(
            F.col("icao24").isNotNull()
            & (F.col("icao24") != "")
            & F.col("snapshot_epoch").isNotNull()
            & (F.col("latitude").isNull() | F.col("latitude").between(-90.0, 90.0))
            & (F.col("longitude").isNull() | F.col("longitude").between(-180.0, 180.0))
        )
        .withColumn(
            "telemetry_sk",
            F.sha2(F.concat_ws("|", F.col("icao24"), F.col("snapshot_epoch").cast("string")), 256),
        )
    )

    dedup_win = Window.partitionBy("telemetry_sk").orderBy(F.col("_ingestion_ts").desc_nulls_last())
    return (
        staged.withColumn("_rn", F.row_number().over(dedup_win))
        .filter(F.col("_rn") == 1)
        .select(
            F.col("telemetry_sk"),
            F.col("snapshot_epoch").cast("long").alias("snapshot_epoch"),
            F.to_timestamp(F.col("snapshot_timestamp_utc")).alias("snapshot_timestamp_utc"),
            F.col("snapshot_date"),
            F.col("region_name"),
            F.col("icao24"),
            F.col("callsign"),
            F.trim(F.col("origin_country")).alias("origin_country"),
            F.col("latitude").cast("double").alias("latitude"),
            F.col("longitude").cast("double").alias("longitude"),
            F.col("baro_altitude").cast("double").alias("baro_altitude_m"),
            F.round(F.col("baro_altitude").cast("double") * F.lit(3.28084), 1).alias("altitude_ft"),
            F.col("velocity").cast("double").alias("velocity_ms"),
            F.round(F.col("velocity").cast("double") * F.lit(3.6), 1).alias("velocity_kmh"),
            F.col("true_track").cast("double").alias("true_track_deg"),
            F.col("vertical_rate").cast("double").alias("vertical_rate_ms"),
            F.col("on_ground").cast("boolean").alias("on_ground"),
            F.col("_ingestion_ts"),
            F.lit(batch_id).alias("_silver_batch_id"),
            F.current_timestamp().alias("_silver_processed_ts"),
        )
    )
