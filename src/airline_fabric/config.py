"""Configuration loader for Airline Data Fabric pipelines and notebooks.

Uses only the Python standard library so it works identically in local development,
CI pipelines, and Microsoft Fabric Spark notebooks without extra pip installs.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

DEFAULT_CONFIG_PATH = Path(__file__).resolve().parents[2] / "config" / "pipeline_config.json"


@dataclass(frozen=True)
class DataQualityThresholds:
    max_quarantine_rate_pct: float
    delay_threshold_minutes: int
    valid_cancellation_codes: tuple[str, ...]
    min_flight_distance_miles: int
    max_flight_distance_miles: int


@dataclass(frozen=True)
class PipelineConfig:
    project_name: str
    environment: str
    lakehouse_name: str
    lakehouse_paths: dict[str, str]
    tables: dict[str, dict[str, str]]
    sources: dict[str, Any]
    data_quality: DataQualityThresholds

    def bts_monthly_url(self, year: int, month: int) -> str:
        """Build the official U.S. BTS pre-zipped monthly download URL."""
        if not (1 <= month <= 12):
            raise ValueError(f"Month must be between 1 and 12, got {month}")
        if year < 1987:
            raise ValueError(f"BTS On-Time data starts in 1987, got {year}")
        template: str = self.sources["bts_on_time"]["url_template"]
        return template.format(year=year, month=month)

    def opensky_bbox(self, region: str | None = None) -> dict[str, float]:
        """Return bounding box coordinates for the requested OpenSky region."""
        opensky = self.sources["opensky_live"]
        target = region or opensky["default_region"]
        boxes = opensky["bounding_boxes"]
        if target not in boxes:
            raise KeyError(f"Unknown OpenSky region '{target}'. Available: {sorted(boxes)}")
        return dict(boxes[target])


def load_config(path: str | Path | None = None) -> PipelineConfig:
    """Load and validate pipeline_config.json into a typed PipelineConfig."""
    config_path = Path(path) if path is not None else DEFAULT_CONFIG_PATH
    with config_path.open("r", encoding="utf-8") as fh:
        raw = json.load(fh)

    project = raw["project"]
    dq = raw["data_quality"]
    return PipelineConfig(
        project_name=project["name"],
        environment=project["environment"],
        lakehouse_name=project["lakehouse_name"],
        lakehouse_paths=raw["lakehouse_paths"],
        tables=raw["tables"],
        sources=raw["sources"],
        data_quality=DataQualityThresholds(
            max_quarantine_rate_pct=float(dq["max_quarantine_rate_pct"]),
            delay_threshold_minutes=int(dq["delay_threshold_minutes"]),
            valid_cancellation_codes=tuple(dq["valid_cancellation_codes"]),
            min_flight_distance_miles=int(dq["min_flight_distance_miles"]),
            max_flight_distance_miles=int(dq["max_flight_distance_miles"]),
        ),
    )
