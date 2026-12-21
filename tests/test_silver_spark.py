"""PySpark integration tests for Silver transformations, quarantine routing, and deduplication.

Automatically runs in GitHub Actions CI (Ubuntu + Python 3.11 + Java 17 + PySpark 3.5).
Gracefully skipped on local machines without PySpark/Java installed.
"""

from __future__ import annotations

import shutil
import unittest
from datetime import datetime, timezone

from airline_fabric.config import load_config
from airline_fabric.quality import compute_flight_sk

try:
    from pyspark.sql import SparkSession

    from airline_fabric.transformations.silver_spark import (
        transform_bronze_airports_to_silver,
        transform_bronze_flights_to_silver,
        transform_bronze_opensky_to_silver,
        transform_bronze_weather_to_silver,
        validate_required_columns,
    )

    PYSPARK_AVAILABLE = shutil.which("java") is not None
except ImportError:
    PYSPARK_AVAILABLE = False


@unittest.skipUnless(PYSPARK_AVAILABLE, "Requires local PySpark and Java runtime (runs in CI)")
class TestSilverSparkTransformations(unittest.TestCase):
    spark: SparkSession

    @classmethod
    def setUpClass(cls) -> None:
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("airline-data-fabric-silver-tests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def test_flights_dq_quarantine_and_deduplication(self) -> None:
        dq = load_config().data_quality
        t1 = datetime(2024, 11, 1, 10, 0, 0, tzinfo=timezone.utc)
        t2 = datetime(2024, 11, 2, 10, 0, 0, tzinfo=timezone.utc)

        rows = [
            # Valid row (older ingestion)
            (
                "2024-10-29", "UA", "N100UA", "1885", "EWR", "PHX", "2400", "0010", "10.00",
                "0330", "20.00", "0.00", "", "0.00", "300.00", "310.00", "280.00", "2133.00",
                "20.00", "0.00", "0.00", "0.00", "0.00", t1,
            ),
            # Duplicate natural key with newer ingestion & updated ArrDelay -> must win dedup
            (
                "2024-10-29", "UA", "N100UA", "1885", "EWR", "PHX", "2400", "0010", "10.00",
                "0335", "25.00", "0.00", "", "0.00", "300.00", "315.00", "285.00", "2133.00",
                "25.00", "0.00", "0.00", "0.00", "0.00", t2,
            ),
            # Valid cancelled flight with NULL ArrDelay -> must pass DQ
            (
                "2024-10-29", "DL", "", "402", "ATL", "MIA", "0830", "", "",
                "", "", "1.00", "B", "0.00", "120.00", "", "", "594.00",
                "", "", "", "", "", t1,
            ),
            # Invalid flight (Origin == Dest, negative Distance) -> must go to quarantine
            (
                "2024-10-29", "AA", "N200AA", "999", "JFK", "JFK", "1400", "1405", "5.00",
                "1500", "0.00", "0.00", "", "0.00", "60.00", "55.00", "40.00", "-10.00",
                "", "", "", "", "", t1,
            ),
        ]
        cols = [
            "FlightDate", "Reporting_Airline", "Tail_Number", "Flight_Number_Reporting_Airline",
            "Origin", "Dest", "CRSDepTime", "DepTime", "DepDelay", "ArrTime", "ArrDelay",
            "Cancelled", "CancellationCode", "Diverted", "CRSElapsedTime", "ActualElapsedTime",
            "AirTime", "Distance", "CarrierDelay", "WeatherDelay", "NASDelay", "SecurityDelay",
            "LateAircraftDelay", "_ingestion_ts",
        ]
        df_bronze = self.spark.createDataFrame(rows, schema=cols)

        df_valid, df_quarantine = transform_bronze_flights_to_silver(
            df_bronze, dq, batch_id="test_batch_1"
        )

        valid_rows = {r["airline_code"]: r for r in df_valid.collect()}
        quarantined_rows = df_quarantine.collect()

        self.assertEqual(len(valid_rows), 2)
        self.assertEqual(len(quarantined_rows), 1)

        ua = valid_rows["UA"]
        # Verify Spark SHA-256 matches pure-Python deterministic key byte-for-byte
        expected_sk = compute_flight_sk("2024-10-29", "UA", "1885", "EWR", "PHX", "0000")
        self.assertEqual(ua["flight_sk"], expected_sk)
        self.assertEqual(ua["scheduled_dep_hhmm"], "0000")
        self.assertEqual(ua["arr_delay_minutes"], 25)  # Newer batch won dedup
        self.assertTrue(ua["is_delayed_15"])

        dl = valid_rows["DL"]
        self.assertTrue(dl["is_cancelled"])
        self.assertEqual(dl["cancellation_code"], "B")

        reasons = set(quarantined_rows[0]["_rejection_reasons"])
        self.assertIn("ORIGIN_EQUALS_DEST", reasons)
        self.assertIn("INVALID_DISTANCE", reasons)

    def test_schema_drift_raises_error(self) -> None:
        df = self.spark.createDataFrame([("2024-10-01",)], ["FlightDate"])
        with self.assertRaises(ValueError):
            validate_required_columns(df, ["FlightDate", "Origin"])

    def test_airports_dedup_prefers_large_airport(self) -> None:
        t1 = datetime(2024, 11, 1, 0, 0, 0, tzinfo=timezone.utc)
        rows = [
            ("BUD", "LHBP", "Budapest Small Helipad", "small_airport", "Budapest", "HU-BU", "HU", "EU", "47.43", "19.26", "495", "no", t1),
            ("BUD", "LHBP", "Budapest Liszt Ferenc International Airport", "large_airport", "Budapest", "HU-BU", "HU", "EU", "47.4369", "19.2556", "495", "yes", t1),
            ("", "XXXX", "No IATA Airport", "small_airport", "Nowhere", "HU-BU", "HU", "EU", "47.0", "19.0", "100", "no", t1),
        ]
        cols = [
            "iata_code", "icao_code", "name", "type", "municipality", "iso_region",
            "iso_country", "continent", "latitude_deg", "longitude_deg", "elevation_ft",
            "scheduled_service", "_ingestion_ts",
        ]
        df = self.spark.createDataFrame(rows, schema=cols)
        out = transform_bronze_airports_to_silver(df, batch_id="test_air").collect()
        self.assertEqual(len(out), 1)
        self.assertEqual(out[0]["airport_type"], "large_airport")
        self.assertEqual(out[0]["city"], "Budapest")

    def test_weather_and_opensky_silver_transforms(self) -> None:
        t1 = datetime(2024, 11, 1, 0, 0, 0, tzinfo=timezone.utc)
        wx_df = self.spark.createDataFrame(
            [("ATL", "2024-10-01", 33.64, -84.42, 75, 20.0, 10.0, 35.0, 0.0, 55.0, t1)],
            [
                "airport_iata", "weather_date", "latitude", "longitude", "weather_code",
                "temperature_2m_max", "temperature_2m_min", "precipitation_sum",
                "snowfall_sum", "wind_speed_10m_max", "_ingestion_ts",
            ],
        )
        wx_out = transform_bronze_weather_to_silver(wx_df, batch_id="test_wx").collect()
        self.assertEqual(len(wx_out), 1)
        self.assertTrue(wx_out[0]["is_severe_weather"])

        sky_df = self.spark.createDataFrame(
            [
                (1730000000, "2024-10-27T02:13:20+00:00", "2024-10-27", "central_europe_hungary", "3c5eea", "ewg757 ", "Germany", 47.43, 19.25, 1000.0, 100.0, 90.0, 0.0, False, t1),
                (1730000000, "2024-10-27T02:13:20+00:00", "2024-10-27", "central_europe_hungary", "badlat", "BAD1", "Germany", 120.0, 19.25, 1000.0, 100.0, 90.0, 0.0, False, t1),
            ],
            [
                "snapshot_epoch", "snapshot_timestamp_utc", "snapshot_date", "region_name",
                "icao24", "callsign", "origin_country", "latitude", "longitude",
                "baro_altitude", "velocity", "true_track", "vertical_rate", "on_ground", "_ingestion_ts",
            ],
        )
        sky_out = transform_bronze_opensky_to_silver(sky_df, batch_id="test_sky").collect()
        self.assertEqual(len(sky_out), 1)
        self.assertEqual(sky_out[0]["callsign"], "EWG757")
        self.assertEqual(sky_out[0]["velocity_kmh"], 360.0)
        self.assertAlmostEqual(sky_out[0]["altitude_ft"], 3280.8, places=1)


if __name__ == "__main__":
    unittest.main()
