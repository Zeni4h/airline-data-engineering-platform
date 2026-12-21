"""Ingestion helpers for BTS batch files, OurAirports, Open-Meteo, and OpenSky APIs."""

from airline_fabric.ingestion.audit import (
    PipelineAuditRecord,
    build_audit_record,
    generate_batch_id,
)
from airline_fabric.ingestion.sources import (
    OPENSKY_STATE_COLUMNS,
    download_file_chunked,
    extract_bts_csv,
    fetch_json_with_retry,
    fetch_open_meteo_for_airports,
    fetch_opensky_states,
    flatten_open_meteo_response,
    get_opensky_oauth_token,
    is_trailing_empty_column,
    parse_opensky_payload,
)

__all__ = [
    "OPENSKY_STATE_COLUMNS",
    "PipelineAuditRecord",
    "build_audit_record",
    "download_file_chunked",
    "extract_bts_csv",
    "fetch_json_with_retry",
    "fetch_open_meteo_for_airports",
    "fetch_opensky_states",
    "flatten_open_meteo_response",
    "generate_batch_id",
    "get_opensky_oauth_token",
    "is_trailing_empty_column",
    "parse_opensky_payload",
]
