"""Structured audit logging helpers for Bronze, Silver, and Gold pipeline runs."""

from __future__ import annotations

import uuid
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Any


def generate_batch_id(prefix: str = "batch") -> str:
    """Create a sortable, collision-resistant UTC batch identifier."""
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    short_id = uuid.uuid4().hex[:8]
    return f"{prefix}_{ts}_{short_id}"


@dataclass(frozen=True)
class PipelineAuditRecord:
    batch_id: str
    pipeline_stage: str
    source_name: str
    target_table: str
    rows_read: int
    rows_written: int
    rows_quarantined: int
    status: str
    started_at_utc: str
    finished_at_utc: str
    duration_seconds: float
    error_message: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def build_audit_record(
    *,
    batch_id: str,
    pipeline_stage: str,
    source_name: str,
    target_table: str,
    rows_read: int,
    rows_written: int,
    started_at: datetime,
    finished_at: datetime | None = None,
    rows_quarantined: int = 0,
    status: str = "SUCCEEDED",
    error_message: str | None = None,
) -> PipelineAuditRecord:
    """Build a normalized audit record ready to append into bronze_pipeline_audit."""
    end_dt = finished_at or datetime.now(timezone.utc)
    if started_at.tzinfo is None:
        started_at = started_at.replace(tzinfo=timezone.utc)
    if end_dt.tzinfo is None:
        end_dt = end_dt.replace(tzinfo=timezone.utc)

    duration = round(max((end_dt - started_at).total_seconds(), 0.0), 3)
    return PipelineAuditRecord(
        batch_id=batch_id,
        pipeline_stage=pipeline_stage,
        source_name=source_name,
        target_table=target_table,
        rows_read=int(rows_read),
        rows_written=int(rows_written),
        rows_quarantined=int(rows_quarantined),
        status=status,
        started_at_utc=started_at.isoformat(),
        finished_at_utc=end_dt.isoformat(),
        duration_seconds=duration,
        error_message=error_message,
    )
