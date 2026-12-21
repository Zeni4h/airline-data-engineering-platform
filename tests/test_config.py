"""Unit tests for pipeline configuration loading and validation."""

from __future__ import annotations

import unittest

from airline_fabric.config import load_config


class TestPipelineConfig(unittest.TestCase):
    def test_load_default_config(self) -> None:
        cfg = load_config()
        self.assertEqual(cfg.project_name, "airline-data-fabric")
        self.assertEqual(cfg.lakehouse_name, "lh_airline_platform")
        self.assertIn("gold", cfg.tables)
        self.assertEqual(cfg.tables["gold"]["fact_flight"], "gold_fact_flight")

    def test_bts_monthly_url_formatting(self) -> None:
        cfg = load_config()
        url = cfg.bts_monthly_url(2024, 10)
        self.assertTrue(
            url.endswith("On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2024_10.zip")
        )

    def test_bts_monthly_url_invalid_month_raises(self) -> None:
        cfg = load_config()
        with self.assertRaises(ValueError):
            cfg.bts_monthly_url(2024, 13)

    def test_opensky_default_bbox(self) -> None:
        cfg = load_config()
        bbox = cfg.opensky_bbox()
        self.assertEqual(set(bbox.keys()), {"lamin", "lomin", "lamax", "lomax"})
        self.assertLess(bbox["lamin"], bbox["lamax"])
        self.assertLess(bbox["lomin"], bbox["lomax"])

    def test_data_quality_thresholds(self) -> None:
        cfg = load_config()
        self.assertEqual(cfg.data_quality.delay_threshold_minutes, 15)
        self.assertEqual(cfg.data_quality.valid_cancellation_codes, ("A", "B", "C", "D"))


if __name__ == "__main__":
    unittest.main()
