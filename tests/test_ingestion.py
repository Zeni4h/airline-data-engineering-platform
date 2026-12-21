"""Unit tests for Bronze ingestion parsers, audit records, and Fabric notebook integrity."""

from __future__ import annotations

import ast
import json
import tempfile
import unittest
import zipfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

from airline_fabric.ingestion import (
    build_audit_record,
    extract_bts_csv,
    fetch_open_meteo_for_airports,
    flatten_open_meteo_response,
    generate_batch_id,
    is_trailing_empty_column,
    parse_opensky_payload,
)

REPO_ROOT = Path(__file__).resolve().parents[1]


class TestIngestionHelpers(unittest.TestCase):
    def test_is_trailing_empty_column(self) -> None:
        self.assertTrue(is_trailing_empty_column(""))
        self.assertTrue(is_trailing_empty_column("   "))
        self.assertTrue(is_trailing_empty_column("_c109"))
        self.assertTrue(is_trailing_empty_column("_c0"))
        self.assertFalse(is_trailing_empty_column("FlightDate"))
        self.assertFalse(is_trailing_empty_column("_batch_id"))

    def test_extract_bts_csv(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            zip_path = tmp_path / "bts_sample.zip"
            with zipfile.ZipFile(zip_path, "w") as zf:
                zf.writestr("readme.txt", "metadata")
                zf.writestr("flights_2024_10.csv", "FlightDate,Origin,Dest\n2024-10-01,ATL,JFK\n")

            csv_path = extract_bts_csv(zip_path, tmp_path / "extracted")
            self.assertTrue(csv_path.exists())
            self.assertEqual(csv_path.name, "flights_2024_10.csv")
            self.assertIn("2024-10-01,ATL,JFK", csv_path.read_text(encoding="utf-8"))

    def test_flatten_open_meteo_response(self) -> None:
        payload = {
            "latitude": 33.64,
            "longitude": -84.43,
            "daily": {
                "time": ["2024-10-01", "2024-10-02"],
                "weather_code": [51, 3],
                "temperature_2m_max": [26.1, 24.0],
                "precipitation_sum": [0.2, 0.0],
            },
        }
        rows = flatten_open_meteo_response(" atl ", payload)
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["airport_iata"], "ATL")
        self.assertEqual(rows[0]["weather_date"], "2024-10-01")
        self.assertEqual(rows[0]["weather_code"], 51)
        self.assertEqual(rows[1]["precipitation_sum"], 0.0)

    def test_parse_opensky_payload(self) -> None:
        payload = {
            "time": 1730000000,
            "states": [
                [
                    "3C5EEA ",
                    "EWG757  ",
                    "Germany",
                    1730000000,
                    1730000000,
                    19.25,
                    47.43,
                    3436.6,
                    False,
                    170.2,
                    90.0,
                    -2.5,
                    [1, 2],
                    3500.0,
                    "1000",
                    False,
                    0,
                ],
                [
                    "4400f8",
                    "   ",
                    "Austria",
                    None,
                    1730000000,
                    16.5,
                    48.1,
                    None,
                    True,
                    0.0,
                    None,
                    None,
                    None,
                    None,
                    None,
                    False,
                    0,
                ],
            ],
        }
        rows = parse_opensky_payload(payload, region_name="central_europe_hungary")
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["icao24"], "3c5eea")
        self.assertEqual(rows[0]["callsign"], "EWG757")
        self.assertEqual(rows[0]["sensors"], "[1, 2]")
        self.assertEqual(rows[0]["region_name"], "central_europe_hungary")
        self.assertIsNone(rows[1]["callsign"])
        self.assertTrue(rows[1]["on_ground"])

    def test_build_audit_record_and_batch_id(self) -> None:
        batch_id = generate_batch_id("bronze")
        self.assertTrue(batch_id.startswith("bronze_"))
        start = datetime(2024, 10, 1, 12, 0, 0, tzinfo=timezone.utc)
        end = start + timedelta(seconds=12.5)
        rec = build_audit_record(
            batch_id=batch_id,
            pipeline_stage="bronze",
            source_name="bts_on_time",
            target_table="bronze_bts_flights",
            rows_read=615497,
            rows_written=615497,
            started_at=start,
            finished_at=end,
        )
        as_dict = rec.to_dict()
        self.assertEqual(as_dict["status"], "SUCCEEDED")
        self.assertEqual(as_dict["duration_seconds"], 12.5)
        self.assertEqual(as_dict["rows_quarantined"], 0)

    def test_fetch_open_meteo_batches_multiple_airports(self) -> None:
        airports = [
            {"iata_code": "ATL", "latitude": 33.6407, "longitude": -84.4277},
            {"iata_code": "ORD", "latitude": 41.9742, "longitude": -87.9073},
            {"iata_code": "DFW", "latitude": 32.8998, "longitude": -97.0403},
        ]
        batch_1_response = [
            {"latitude": 33.64, "longitude": -84.43, "daily": {"time": ["2024-10-01"], "weather_code": [3]}},
            {"latitude": 41.97, "longitude": -87.91, "daily": {"time": ["2024-10-01"], "weather_code": [61]}},
        ]
        batch_2_response = {
            "latitude": 32.90,
            "longitude": -97.04,
            "daily": {"time": ["2024-10-01"], "weather_code": [0]},
        }
        with patch(
            "airline_fabric.ingestion.sources.fetch_json_with_retry",
            side_effect=[batch_1_response, batch_2_response],
        ) as mock_fetch:
            rows = fetch_open_meteo_for_airports(
                "https://archive-api.open-meteo.com/v1/archive",
                airports,
                "2024-10-01",
                "2024-10-01",
                ["weather_code"],
                batch_size=2,
                pause_seconds=0.0,
            )
        self.assertEqual(mock_fetch.call_count, 2)
        self.assertEqual([r["airport_iata"] for r in rows], ["ATL", "ORD", "DFW"])
        self.assertEqual([r["weather_code"] for r in rows], [3, 61, 0])


class TestFabricNotebooksSyntax(unittest.TestCase):
    def test_notebooks_are_valid_json_and_python_ast(self) -> None:
        nb_dir = REPO_ROOT / "fabric" / "notebooks"
        notebooks = sorted(nb_dir.glob("*.ipynb"))
        self.assertGreaterEqual(len(notebooks), 2)
        for nb_path in notebooks:
            nb = json.loads(nb_path.read_text(encoding="utf-8"))
            self.assertEqual(nb.get("nbformat"), 4, f"{nb_path.name} must be nbformat 4")
            param_cells = [
                c for c in nb["cells"] if "parameters" in c.get("metadata", {}).get("tags", [])
            ]
            self.assertEqual(
                len(param_cells),
                1,
                f"{nb_path.name} must have exactly one Fabric 'parameters' cell",
            )
            for idx, cell in enumerate(nb["cells"]):
                if cell.get("cell_type") == "code":
                    source = "".join(cell.get("source", []))
                    ast.parse(source, filename=f"{nb_path.name}#cell{idx}")


if __name__ == "__main__":
    unittest.main()
