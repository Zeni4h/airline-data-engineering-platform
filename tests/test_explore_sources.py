"""Tests for live data source exploration."""

from __future__ import annotations

import json
import unittest
from unittest.mock import patch

from airline_fabric.config import load_config
from scripts.explore_sources import probe_opensky_live


class TestOpenSkyProbe(unittest.TestCase):
    def test_short_state_row_is_mapped_without_requiring_all_columns(self) -> None:
        state = ["abc123", " CALL ", "United States", 1, 1, 1.0, 2.0, 3.0, False, 4.0, 5.0]
        payload = json.dumps({"time": 1, "states": [state]}).encode()

        with patch("scripts.explore_sources._http_get", return_value=(200, payload)):
            result = probe_opensky_live(load_config(), "central_europe_hungary")

        self.assertEqual(
            result["sample_aircraft"],
            [
                {
                    "icao24": "abc123",
                    "callsign": "CALL",
                    "origin_country": "United States",
                    "baro_altitude": 3.0,
                    "velocity": 4.0,
                    "on_ground": False,
                }
            ],
        )


if __name__ == "__main__":
    unittest.main()
