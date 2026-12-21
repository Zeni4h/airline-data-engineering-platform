"""Pure-Python unit tests for Silver Data Quality rules, normalizers, and guardrails."""

from __future__ import annotations

import unittest

from airline_fabric.config import load_config
from airline_fabric.quality import (
    check_quarantine_threshold,
    compute_flight_sk,
    dep_time_bucket,
    evaluate_flight_row,
    normalize_hhmm,
    parse_bts_bool,
    parse_bts_int,
)


def _valid_bts_row(**overrides: str) -> dict[str, str]:
    base = {
        "FlightDate": "2024-10-29",
        "Reporting_Airline": "UA",
        "Tail_Number": "N12345",
        "Flight_Number_Reporting_Airline": "1885",
        "Origin": "EWR",
        "Dest": "PHX",
        "CRSDepTime": "1300",
        "DepTime": "1251",
        "DepDelay": "-9.00",
        "ArrTime": "1538",
        "ArrDelay": "-22.00",
        "Cancelled": "0.00",
        "CancellationCode": "",
        "Diverted": "0.00",
        "CRSElapsedTime": "300.00",
        "ActualElapsedTime": "287.00",
        "AirTime": "265.00",
        "Distance": "2133.00",
        "CarrierDelay": "",
        "WeatherDelay": "",
        "NASDelay": "",
        "SecurityDelay": "",
        "LateAircraftDelay": "",
    }
    base.update(overrides)
    return base


class TestSilverQualityRules(unittest.TestCase):
    def setUp(self) -> None:
        self.dq = load_config().data_quality

    def test_normalize_hhmm_handles_2400_and_padding(self) -> None:
        self.assertEqual(normalize_hhmm("2400"), "0000")
        self.assertEqual(normalize_hhmm("5"), "0005")
        self.assertEqual(normalize_hhmm("930"), "0930")
        self.assertEqual(normalize_hhmm("1300.0"), "1300")
        self.assertIsNone(normalize_hhmm("2599"))
        self.assertIsNone(normalize_hhmm("1265"))
        self.assertIsNone(normalize_hhmm(""))
        self.assertIsNone(normalize_hhmm(None))

    def test_parse_bts_int_and_bool(self) -> None:
        self.assertEqual(parse_bts_int("-9.00"), -9)
        self.assertEqual(parse_bts_int("2133.00"), 2133)
        self.assertIsNone(parse_bts_int(""))
        self.assertIsNone(parse_bts_int("NaN"))
        self.assertFalse(parse_bts_bool("0.00"))
        self.assertTrue(parse_bts_bool("1.00"))
        self.assertIsNone(parse_bts_bool("2.00"))

    def test_dep_time_bucket(self) -> None:
        self.assertEqual(dep_time_bucket(0), "Late Night")
        self.assertEqual(dep_time_bucket(6), "Early Morning")
        self.assertEqual(dep_time_bucket(10), "Morning")
        self.assertEqual(dep_time_bucket(14), "Afternoon")
        self.assertEqual(dep_time_bucket(19), "Evening")
        self.assertEqual(dep_time_bucket(22), "Late Night")
        self.assertEqual(dep_time_bucket(None), "Unknown")

    def test_evaluate_valid_completed_flight(self) -> None:
        cleaned, reasons = evaluate_flight_row(_valid_bts_row(), self.dq)
        self.assertEqual(reasons, [])
        assert cleaned is not None
        self.assertEqual(cleaned["flight_year_month"], "2024-10")
        self.assertEqual(cleaned["dep_delay_minutes"], -9)
        self.assertEqual(cleaned["arr_delay_minutes"], -22)
        self.assertFalse(cleaned["is_delayed_15"])
        self.assertEqual(cleaned["cancellation_code"], "NONE")
        self.assertEqual(cleaned["dep_time_bucket"], "Afternoon")

    def test_evaluate_midnight_2400_and_delayed_15(self) -> None:
        cleaned, reasons = evaluate_flight_row(
            _valid_bts_row(CRSDepTime="2400", ArrDelay="42.00", WeatherDelay="42.00"),
            self.dq,
        )
        self.assertEqual(reasons, [])
        assert cleaned is not None
        self.assertEqual(cleaned["scheduled_dep_hhmm"], "0000")
        self.assertEqual(cleaned["scheduled_dep_hour"], 0)
        self.assertEqual(cleaned["dep_time_bucket"], "Late Night")
        self.assertTrue(cleaned["is_delayed_15"])
        self.assertEqual(cleaned["weather_delay_min"], 42)

    def test_evaluate_cancelled_flight_allows_null_arr_delay(self) -> None:
        cleaned, reasons = evaluate_flight_row(
            _valid_bts_row(Cancelled="1.00", CancellationCode="B", DepTime="", DepDelay="", ArrTime="", ArrDelay=""),
            self.dq,
        )
        self.assertEqual(reasons, [])
        assert cleaned is not None
        self.assertTrue(cleaned["is_cancelled"])
        self.assertEqual(cleaned["cancellation_code"], "B")
        self.assertIsNone(cleaned["arr_delay_minutes"])

    def test_evaluate_quarantines_invalid_rows(self) -> None:
        bad_row = _valid_bts_row(
            Origin="ATL",
            Dest="ATL",
            Distance="-50.00",
            ArrDelay="",
            Cancelled="0.00",
            Diverted="0.00",
        )
        cleaned, reasons = evaluate_flight_row(bad_row, self.dq)
        self.assertIsNone(cleaned)
        self.assertIn("ORIGIN_EQUALS_DEST", reasons)
        self.assertIn("INVALID_DISTANCE", reasons)
        self.assertIn("NULL_ARR_DELAY_ON_COMPLETED_FLIGHT", reasons)

    def test_evaluate_quarantines_invalid_cancellation_code(self) -> None:
        bad_row = _valid_bts_row(Cancelled="1.00", CancellationCode="Z", ArrDelay="")
        cleaned, reasons = evaluate_flight_row(bad_row, self.dq)
        self.assertIsNone(cleaned)
        self.assertIn("INVALID_CANCELLATION_CODE", reasons)

    def test_compute_flight_sk_is_deterministic(self) -> None:
        k1 = compute_flight_sk("2024-10-29", "ua", "1885", "ewr", "phx", "1300")
        k2 = compute_flight_sk("2024-10-29", "UA", "1885", "EWR", "PHX", "1300")
        self.assertEqual(k1, k2)
        self.assertEqual(len(k1), 64)

    def test_quarantine_threshold_guardrail(self) -> None:
        self.assertEqual(check_quarantine_threshold(1000, 10, 5.0), 1.0)
        with self.assertRaises(ValueError):
            check_quarantine_threshold(100, 6, 5.0)


if __name__ == "__main__":
    unittest.main()
