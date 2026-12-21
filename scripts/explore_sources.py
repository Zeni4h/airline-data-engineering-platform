"""Step 1 — Live Data Source Exploration & Schema Profiler.

Connects to all four real-world data sources configured in config/pipeline_config.json
to verify availability, inspect schemas, and profile sample records before building
the Microsoft Fabric Bronze/Silver/Gold pipelines.

Usage:
    python scripts/explore_sources.py
    python scripts/explore_sources.py --include-bts --year 2024 --month 10
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import sys
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "src"))

from airline_fabric.config import PipelineConfig, load_config  # noqa: E402

USER_AGENT = "AirlineDataFabric/0.1 (Educational Portfolio Project)"
OPENSKY_STATE_COLUMNS = [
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
]


def _http_get(url: str, timeout: int = 30) -> tuple[int, bytes]:
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.status, resp.read()


def _http_download_file(url: str, dest: Path, timeout: int = 60, chunk_size: int = 1024 * 1024) -> int:
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    tmp_dest = dest.with_suffix(dest.suffix + ".part")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        total_bytes = int(resp.headers.get("Content-Length", "0"))
        downloaded = 0
        with tmp_dest.open("wb") as out_fh:
            while True:
                chunk = resp.read(chunk_size)
                if not chunk:
                    break
                out_fh.write(chunk)
                downloaded += len(chunk)
                if total_bytes > 0:
                    pct = (downloaded / total_bytes) * 100
                    print(
                        f"    downloaded {downloaded / (1024 * 1024):.1f} / {total_bytes / (1024 * 1024):.1f} MB ({pct:.0f}%)",
                        flush=True,
                    )
        tmp_dest.replace(dest)
        return resp.status


def _http_head(url: str, timeout: int = 20) -> tuple[int, dict[str, str]]:
    req = urllib.request.Request(url, method="HEAD", headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.status, dict(resp.headers.items())


def probe_ourairports(cfg: PipelineConfig) -> dict[str, Any]:
    url = cfg.sources["ourairports"]["airports_url"]
    print(f"\n[1/4] Profiling OurAirports CSV: {url}")
    status, payload = _http_get(url, timeout=45)
    reader = csv.DictReader(io.StringIO(payload.decode("utf-8", errors="replace")))
    rows = list(reader)
    with_iata = [r for r in rows if r.get("iata_code") and len(r["iata_code"].strip()) == 3]
    us_large = [
        r for r in with_iata if r.get("iso_country") == "US" and r.get("type") == "large_airport"
    ]
    hu_airports = [r for r in with_iata if r.get("iso_country") == "HU"]

    summary = {
        "http_status": status,
        "total_rows": len(rows),
        "rows_with_3char_iata": len(with_iata),
        "us_large_airports": len(us_large),
        "hungary_iata_airports": [r["iata_code"] for r in hu_airports],
        "columns": reader.fieldnames or [],
    }
    print(f"  OK ({status}) | Total rows: {summary['total_rows']:,} | With IATA: {summary['rows_with_3char_iata']:,}")
    print(f"  US large airports: {summary['us_large_airports']} | Hungary IATA airports: {summary['hungary_iata_airports']}")
    print(f"  Columns ({len(summary['columns'])}): {', '.join(summary['columns'][:10])} ...")
    return summary


def probe_open_meteo(cfg: PipelineConfig) -> dict[str, Any]:
    base_url = cfg.sources["open_meteo_weather"]["archive_url"]
    daily_vars = ",".join(cfg.sources["open_meteo_weather"]["daily_variables"])
    # Sample query for Atlanta (ATL) — busiest U.S. hub
    params = urllib.parse.urlencode(
        {
            "latitude": 33.6407,
            "longitude": -84.4277,
            "start_date": "2024-10-01",
            "end_date": "2024-10-07",
            "daily": daily_vars,
            "timezone": "UTC",
        }
    )
    url = f"{base_url}?{params}"
    print("\n[2/4] Profiling Open-Meteo Weather API (sample ATL 2024-10-01..07)")
    status, payload = _http_get(url, timeout=30)
    data = json.loads(payload.decode("utf-8"))
    daily = data.get("daily", {})
    summary = {
        "http_status": status,
        "sample_airport": "ATL",
        "days_returned": len(daily.get("time", [])),
        "daily_fields": list(daily.keys()),
        "sample_first_day": {k: v[0] for k, v in daily.items() if v},
    }
    print(f"  OK ({status}) | Days returned: {summary['days_returned']} | Fields: {summary['daily_fields']}")
    print(f"  Sample day: {summary['sample_first_day']}")
    return summary


def probe_opensky_live(cfg: PipelineConfig, region: str) -> dict[str, Any]:
    base_url = cfg.sources["opensky_live"]["states_url"]
    bbox = cfg.opensky_bbox(region)
    url = f"{base_url}?{urllib.parse.urlencode(bbox)}"
    print(f"\n[3/4] Profiling OpenSky Live ADS-B API (region={region})")
    try:
        status, payload = _http_get(url, timeout=30)
    except urllib.error.HTTPError as exc:
        print(f"  WARN: OpenSky returned HTTP {exc.code} ({exc.reason}). Anonymous rate limit may apply.")
        return {"http_status": exc.code, "error": str(exc.reason), "region": region}

    data = json.loads(payload.decode("utf-8"))
    states = data.get("states") or []
    sample_records = [
        dict(zip(OPENSKY_STATE_COLUMNS, row[: len(OPENSKY_STATE_COLUMNS)], strict=False))
        for row in states[:3]
    ]
    summary = {
        "http_status": status,
        "region": region,
        "snapshot_epoch": data.get("time"),
        "live_aircraft_count": len(states),
        "schema_columns": OPENSKY_STATE_COLUMNS,
        "sample_aircraft": [
            {
                "icao24": s["icao24"],
                "callsign": (s["callsign"] or "").strip(),
                "origin_country": s["origin_country"],
                "baro_altitude": s["baro_altitude"],
                "velocity": s["velocity"],
                "on_ground": s["on_ground"],
            }
            for s in sample_records
        ],
    }
    print(f"  OK ({status}) | Live aircraft in {region}: {summary['live_aircraft_count']}")
    for ac in summary["sample_aircraft"]:
        print(f"    -> {ac}")
    return summary


def probe_bts_monthly(cfg: PipelineConfig, year: int, month: int, download: bool) -> dict[str, Any]:
    url = cfg.bts_monthly_url(year, month)
    print(f"\n[4/4] Profiling U.S. BTS On-Time Performance ({year}-{month:02d}): {url}")
    if not download:
        try:
            status, headers = _http_head(url, timeout=20)
            size_mb = round(int(headers.get("Content-Length", "0")) / (1024 * 1024), 2)
            print(
                f"  HEAD OK ({status}) | Archive size: {size_mb} MB (re-run with --include-bts to inspect CSV schema)",
                flush=True,
            )
            return {"http_status": status, "url": url, "archive_size_mb": size_mb, "downloaded": False}
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            print(f"  WARN: HEAD failed: {exc}", flush=True)
            return {"http_status": None, "url": url, "error": str(exc), "downloaded": False}

    out_dir = REPO_ROOT / "data" / "raw" / "bts"
    out_dir.mkdir(parents=True, exist_ok=True)
    zip_path = out_dir / f"bts_{year}_{month:02d}.zip"

    if not zip_path.exists():
        print("  Downloading monthly ZIP (approx. 25-40 MB)...", flush=True)
        try:
            status = _http_download_file(url, zip_path, timeout=60)
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            print(f"  WARN: Download failed or timed out: {exc}", flush=True)
            return {"http_status": None, "url": url, "error": str(exc), "downloaded": False}
    else:
        status = 200
        print(f"  Using cached archive: {zip_path}", flush=True)

    with zipfile.ZipFile(zip_path, "r") as zf:
        csv_members = [m for m in zf.namelist() if m.lower().endswith(".csv")]
        if not csv_members:
            raise RuntimeError(f"No CSV found inside {zip_path}")
        member = csv_members[0]
        with zf.open(member) as fh:
            text_stream = io.TextIOWrapper(fh, encoding="utf-8", errors="replace")
            reader = csv.DictReader(text_stream)
            columns = reader.fieldnames or []
            row_count = 0
            cancelled_count = 0
            null_dep_delay = 0
            sample_row: dict[str, str] = {}
            for row in reader:
                row_count += 1
                if row_count == 1:
                    sample_row = {
                        k: row.get(k, "")
                        for k in [
                            "FlightDate",
                            "Reporting_Airline",
                            "Flight_Number_Reporting_Airline",
                            "Origin",
                            "Dest",
                            "CRSDepTime",
                            "DepDelay",
                            "ArrDelay",
                            "Cancelled",
                            "CancellationCode",
                            "Distance",
                        ]
                        if k in row
                    }
                if row.get("Cancelled") in ("1", "1.00"):
                    cancelled_count += 1
                if not row.get("DepDelay"):
                    null_dep_delay += 1

    summary = {
        "http_status": status,
        "url": url,
        "csv_member": member,
        "total_rows": row_count,
        "column_count": len(columns),
        "cancelled_rows": cancelled_count,
        "null_dep_delay_rows": null_dep_delay,
        "sample_key_fields": sample_row,
        "downloaded": True,
    }
    print(f"  OK | CSV: {member} | Rows: {row_count:,} | Columns: {len(columns)} | Cancelled: {cancelled_count:,}")
    print(f"  Sample key fields: {sample_row}")
    return summary


def main() -> int:
    parser = argparse.ArgumentParser(description="Explore live aviation & weather data sources.")
    parser.add_argument("--include-bts", action="store_true", help="Download and profile one full BTS monthly ZIP.")
    parser.add_argument("--year", type=int, default=2024, help="BTS sample year (default: 2024).")
    parser.add_argument("--month", type=int, default=10, help="BTS sample month (default: 10).")
    parser.add_argument("--region", type=str, default=None, help="OpenSky bounding box region key.")
    args = parser.parse_args()

    cfg = load_config()
    region = args.region or cfg.sources["opensky_live"]["default_region"]

    report: dict[str, Any] = {
        "ourairports": probe_ourairports(cfg),
        "open_meteo": probe_open_meteo(cfg),
        "opensky_live": probe_opensky_live(cfg, region),
        "bts_monthly": probe_bts_monthly(cfg, args.year, args.month, download=args.include_bts),
    }

    out_path = REPO_ROOT / "data" / "exploration_profile.json"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(f"\nSaved exploration profile to: {out_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
