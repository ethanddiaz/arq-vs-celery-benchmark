from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, computed_field

EngineType = Literal["arq", "celery"]
WorkloadType = Literal["io", "cpu"]
TaskStatus = Literal["PENDING", "PROCESSING", "COMPLETED", "FAILED"]


def ensure_utc(dt: datetime | None) -> datetime | None:
    """Normalize naive datetimes (e.g. from SQLite) to UTC-aware datetimes."""
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def compute_delta_ms(end: datetime | None, start: datetime | None) -> float | None:
    """Compute non-negative duration in milliseconds rounded to 2 decimal places."""
    end_utc = ensure_utc(end)
    start_utc = ensure_utc(start)
    if end_utc is None or start_utc is None:
        return None
    delta_ms = (end_utc - start_utc).total_seconds() * 1000.0
    return round(max(0.0, delta_ms), 2)


class TaskCreate(BaseModel):
    """Payload to dispatch a single benchmark task to ARQ or Celery."""

    engine: EngineType = Field(..., description="Target queue engine ('arq' or 'celery')")
    workload_type: WorkloadType = Field(
        default="io",
        description="Workload profile ('io' for async/sync sleep, 'cpu' for intensive SHA-256 hashing)",
    )
    steps: int = Field(default=10, ge=1, le=200, description="Number of execution steps")


class RaceCreate(BaseModel):
    """Payload to simultaneously launch identical tasks on ARQ and Celery."""

    workload_type: WorkloadType = Field(
        default="io",
        description="Workload profile ('io' or 'cpu')",
    )
    steps: int = Field(default=10, ge=1, le=200, description="Number of execution steps")


class TaskResponse(BaseModel):
    """Full task representation including calculated lifecycle latencies in milliseconds."""

    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    engine: str
    workload_type: str
    steps: int
    status: str
    progress: int
    result: dict[str, Any] | None = None
    error_message: str | None = None

    created_at: datetime
    enqueued_at: datetime | None = None
    started_at: datetime | None = None
    completed_at: datetime | None = None

    @computed_field  # type: ignore[prop-decorator]
    @property
    def enqueue_latency_ms(self) -> float | None:
        return compute_delta_ms(self.enqueued_at, self.created_at)

    @computed_field  # type: ignore[prop-decorator]
    @property
    def queue_wait_ms(self) -> float | None:
        return compute_delta_ms(self.started_at, self.enqueued_at)

    @computed_field  # type: ignore[prop-decorator]
    @property
    def execution_time_ms(self) -> float | None:
        return compute_delta_ms(self.completed_at, self.started_at)

    @computed_field  # type: ignore[prop-decorator]
    @property
    def total_time_ms(self) -> float | None:
        return compute_delta_ms(self.completed_at, self.created_at)


class RaceResponse(BaseModel):
    """Identifiers for a head-to-head ARQ vs Celery race."""

    arq_task_id: uuid.UUID
    celery_task_id: uuid.UUID
    workload_type: WorkloadType = "io"
    steps: int = 10


class MetricsGroupSummary(BaseModel):
    """Aggregated benchmark latency averages grouped by engine and workload_type."""

    engine: str
    workload_type: str
    total_completed: int
    enqueue_latency_ms: float
    queue_wait_ms: float
    execution_time_ms: float
    total_time_ms: float


class MetricsSummaryResponse(BaseModel):
    """Global benchmark summary across engines and workload types."""

    summary: list[MetricsGroupSummary]
    total_completed: int
