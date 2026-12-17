from __future__ import annotations

import asyncio
import hashlib
import time
from collections.abc import Awaitable, Callable
from datetime import datetime
from typing import Any

from app.schemas import compute_delta_ms

IO_STEP_DELAY_SECONDS: float = 0.25
CPU_SHA256_ITERATIONS: int = 200_000

AsyncStepCallback = Callable[[int, int], Awaitable[None]]
SyncStepCallback = Callable[[int, int], None]


def task_channel(task_id: str) -> str:
    """Canonical Redis Pub/Sub channel for real-time task updates."""
    return f"task_updates:{task_id}"


def compute_step_progress(step: int, total_steps: int) -> int:
    """Calculate integer completion percentage [0..100] for a given 1-based step."""
    if total_steps <= 0:
        return 100
    return min(100, max(0, int(round((step / total_steps) * 100))))


def run_sha256_rounds(seed: str, step: int, iterations: int = CPU_SHA256_ITERATIONS) -> str:
    """Execute intensive CPU-bound chained SHA-256 hashing."""
    digest = f"{seed}:step:{step}".encode("utf-8")
    sha256 = hashlib.sha256
    for _ in range(iterations):
        digest = sha256(digest).digest()
    return digest.hex()


async def io_bound_workload(
    steps: int,
    on_step: AsyncStepCallback | None = None,
    step_delay: float = IO_STEP_DELAY_SECONDS,
) -> dict[str, Any]:
    """Asynchronous I/O-bound workload using non-blocking asyncio.sleep per step."""
    for step in range(1, steps + 1):
        await asyncio.sleep(step_delay)
        progress = compute_step_progress(step, steps)
        if on_step is not None and step < steps:
            await on_step(step, progress)
    return {
        "workload_type": "io",
        "mode": "async",
        "steps_completed": steps,
        "step_delay_seconds": step_delay,
    }


def io_bound_workload_sync(
    steps: int,
    on_step: SyncStepCallback | None = None,
    step_delay: float = IO_STEP_DELAY_SECONDS,
) -> dict[str, Any]:
    """Synchronous I/O-bound workload using blocking time.sleep per step."""
    for step in range(1, steps + 1):
        time.sleep(step_delay)
        progress = compute_step_progress(step, steps)
        if on_step is not None and step < steps:
            on_step(step, progress)
    return {
        "workload_type": "io",
        "mode": "sync_prefork",
        "steps_completed": steps,
        "step_delay_seconds": step_delay,
    }


async def cpu_bound_workload(
    steps: int,
    seed: str = "benchmark",
    on_step: AsyncStepCallback | None = None,
    iterations: int = CPU_SHA256_ITERATIONS,
) -> dict[str, Any]:
    """CPU-bound SHA-256 workload executed on the async worker's event loop."""
    last_digest = ""
    for step in range(1, steps + 1):
        last_digest = run_sha256_rounds(seed=seed, step=step, iterations=iterations)
        progress = compute_step_progress(step, steps)
        if on_step is not None and step < steps:
            await on_step(step, progress)
            # Yield briefly so the event loop flushes the Pub/Sub TCP buffer
            await asyncio.sleep(0)
    return {
        "workload_type": "cpu",
        "mode": "async_event_loop",
        "steps_completed": steps,
        "iterations_per_step": iterations,
        "total_hashes": steps * iterations,
        "digest_sample": last_digest[:16],
    }


def cpu_bound_workload_sync(
    steps: int,
    seed: str = "benchmark",
    on_step: SyncStepCallback | None = None,
    iterations: int = CPU_SHA256_ITERATIONS,
) -> dict[str, Any]:
    """CPU-bound SHA-256 workload executed inside an isolated prefork worker process."""
    last_digest = ""
    for step in range(1, steps + 1):
        last_digest = run_sha256_rounds(seed=seed, step=step, iterations=iterations)
        progress = compute_step_progress(step, steps)
        if on_step is not None and step < steps:
            on_step(step, progress)
    return {
        "workload_type": "cpu",
        "mode": "sync_prefork",
        "steps_completed": steps,
        "iterations_per_step": iterations,
        "total_hashes": steps * iterations,
        "digest_sample": last_digest[:16],
    }


def build_task_update_payload(
    *,
    task_id: str,
    engine: str,
    status: str,
    progress: int,
    created_at: datetime | None,
    enqueued_at: datetime | None,
    started_at: datetime | None,
    reference_time: datetime | None,
    workload_type: str | None = None,
    steps: int | None = None,
    result: dict[str, Any] | None = None,
    error_message: str | None = None,
) -> dict[str, Any]:
    """Build standardized JSON payload emitted on Redis Pub/Sub task_updates:{task_id}."""
    exec_ms = compute_delta_ms(reference_time, started_at) if started_at else None
    total_ms = compute_delta_ms(reference_time, created_at) if reference_time else None

    payload: dict[str, Any] = {
        "task_id": str(task_id),
        "engine": engine,
        "status": status,
        "progress": progress,
        "enqueue_latency_ms": compute_delta_ms(enqueued_at, created_at),
        "queue_wait_ms": compute_delta_ms(started_at, enqueued_at),
        "execution_time_ms": exec_ms,
        "total_time_ms": total_ms,
    }
    if workload_type is not None:
        payload["workload_type"] = workload_type
    if steps is not None:
        payload["steps"] = steps
    if result is not None:
        payload["result"] = result
    if error_message is not None:
        payload["error_message"] = error_message
    return payload
