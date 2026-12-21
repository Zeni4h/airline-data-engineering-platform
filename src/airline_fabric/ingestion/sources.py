"""Pure-Python ingestion clients and payload parsers for all four live sources.

Designed with zero third-party dependencies so the exact same functions run in:
- Microsoft Fabric PySpark notebooks
- Local Windows/Linux development
- GitHub Actions CI unit tests
"""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

USER_AGENT = "AirlineDataFabric/0.1 (Microsoft Fabric Data Engineering Portfolio)"

OPENSKY_STATE_COLUMNS: tuple[str, ...] = (
    "icao24",
    "callsign",
    "origin_country",
    "time_position",
    "last_contact",
    "longitude",
    "latitude",
    "baro_altitude",
    "on_ground",
    "velocity",
    "true_track",
    "vertical_rate",
    "sensors",
    "geo_altitude",
    "squawk",
    "spi",
    "position_source",
)


def is_trailing_empty_column(column_name: str) -> bool:
    """Detect unnamed trailing CSV columns produced by BTS trailing commas.

    Spark names empty CSV headers like `_c109`, while Python's csv module sees `""`.
    """
    stripped = column_name.strip()
    if not stripped:
        return True
    if stripped.startswith("_c") and stripped[2:].isdigit():
        return True
    return False


def download_file_chunked(
    url: str,
    dest_path: str | Path,
    *,
    timeout: int = 60,
    chunk_size: int = 1024 * 1024,
    overwrite: bool = False,
) -> Path:
    """Atomically download a remote file in chunks using a temporary `.part` file."""
    target = Path(dest_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.exists() and not overwrite:
        return target

    tmp_path = target.with_suffix(target.suffix + ".part")
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        with tmp_path.open("wb") as out_fh:
            while True:
                chunk = resp.read(chunk_size)
                if not chunk:
                    break
                out_fh.write(chunk)
    tmp_path.replace(target)
    return target


def extract_bts_csv(zip_path: str | Path, extract_dir: str | Path) -> Path:
    """Extract the primary CSV file from a downloaded BTS monthly ZIP archive."""
    archive = Path(zip_path)
    out_dir = Path(extract_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    with zipfile.ZipFile(archive, "r") as zf:
        csv_members = [m for m in zf.namelist() if m.lower().endswith(".csv")]
        if not csv_members:
            raise ValueError(f"No CSV member found inside BTS archive: {archive}")
        member = csv_members[0]
        target_csv = out_dir / Path(member).name
        with zf.open(member) as src_fh, target_csv.open("wb") as dst_fh:
            while True:
                buf = src_fh.read(1024 * 1024)
                if not buf:
                    break
                dst_fh.write(buf)
    return target_csv


def flatten_open_meteo_response(
    airport_iata: str,
    payload: dict[str, Any],
) -> list[dict[str, Any]]:
    """Flatten an Open-Meteo daily archive JSON response into row-oriented dicts."""
    daily = payload.get("daily") or {}
    dates = daily.get("time") or []
    records: list[dict[str, Any]] = []

    for idx, weather_date in enumerate(dates):
        record: dict[str, Any] = {
            "airport_iata": airport_iata.strip().upper(),
            "weather_date": weather_date,
            "latitude": payload.get("latitude"),
            "longitude": payload.get("longitude"),
        }
        for key, values in daily.items():
            if key == "time":
                continue
            record[key] = values[idx] if idx < len(values) else None
        records.append(record)
    return records


def fetch_open_meteo_for_airports(
    archive_url: str,
    airports: list[dict[str, Any]],
    start_date: str,
    end_date: str,
    daily_variables: list[str],
    *,
    timeout: int = 30,
    pause_seconds: float = 0.25,
) -> list[dict[str, Any]]:
    """Fetch daily historical weather for a list of airport dicts (`iata_code`, `latitude`, `longitude`)."""
    all_records: list[dict[str, Any]] = []
    daily_param = ",".join(daily_variables)

    for idx, airport in enumerate(airports):
        params = urllib.parse.urlencode(
            {
                "latitude": airport["latitude"],
                "longitude": airport["longitude"],
                "start_date": start_date,
                "end_date": end_date,
                "daily": daily_param,
                "timezone": "UTC",
            }
        )
        url = f"{archive_url}?{params}"
        req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
        all_records.extend(flatten_open_meteo_response(airport["iata_code"], payload))
        if pause_seconds > 0 and idx < len(airports) - 1:
            time.sleep(pause_seconds)
    return all_records


def parse_opensky_payload(
    payload: dict[str, Any],
    *,
    region_name: str,
) -> list[dict[str, Any]]:
    """Parse an OpenSky `/states/all` JSON response into named state-vector records."""
    snapshot_epoch = int(payload.get("time") or int(time.time()))
    snapshot_ts = datetime.fromtimestamp(snapshot_epoch, tz=timezone.utc).isoformat()
    states = payload.get("states") or []

    records: list[dict[str, Any]] = []
    for raw_state in states:
        row: dict[str, Any] = {
            "snapshot_epoch": snapshot_epoch,
            "snapshot_timestamp_utc": snapshot_ts,
            "region_name": region_name,
        }
        for col_idx, col_name in enumerate(OPENSKY_STATE_COLUMNS):
            val = raw_state[col_idx] if col_idx < len(raw_state) else None
            if col_name == "callsign" and isinstance(val, str):
                val = val.strip() or None
            elif col_name == "icao24" and isinstance(val, str):
                val = val.strip().lower() or None
            elif col_name == "sensors" and val is not None:
                val = json.dumps(val)
            row[col_name] = val
        records.append(row)
    return records


def get_opensky_oauth_token(
    client_id: str,
    client_secret: str,
    *,
    token_url: str = "https://opensky-network.org/api/users/token",
    timeout: int = 20,
) -> str:
    """Obtain a short-lived OpenSky OAuth2 bearer token using client credentials."""
    body = urllib.parse.urlencode(
        {
            "grant_type": "client_credentials",
            "client_id": client_id,
            "client_secret": client_secret,
        }
    ).encode("utf-8")
    req = urllib.request.Request(
        token_url,
        data=body,
        method="POST",
        headers={
            "User-Agent": USER_AGENT,
            "Content-Type": "application/x-www-form-urlencoded",
        },
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        token_payload = json.loads(resp.read().decode("utf-8"))
    return str(token_payload["access_token"])


def fetch_opensky_states(
    states_url: str,
    bbox: dict[str, float],
    *,
    region_name: str,
    bearer_token: str | None = None,
    timeout: int = 30,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Poll OpenSky `/states/all` for a geographic bounding box and return raw + parsed records."""
    url = f"{states_url}?{urllib.parse.urlencode(bbox)}"
    headers = {"User-Agent": USER_AGENT}
    if bearer_token:
        headers["Authorization"] = f"Bearer {bearer_token}"

    req = urllib.request.Request(url, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        retry_after = exc.headers.get("X-Rate-Limit-Retry-After-Seconds") if exc.headers else None
        detail = f" (retry after {retry_after}s)" if retry_after else ""
        raise RuntimeError(f"OpenSky API HTTP {exc.code}: {exc.reason}{detail}") from exc

    return payload, parse_opensky_payload(payload, region_name=region_name)
