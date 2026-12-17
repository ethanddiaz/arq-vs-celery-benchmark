from __future__ import annotations

import json
import logging
import uuid
from datetime import datetime
from typing import Any

import redis.asyncio as aioredis
from arq.connections import RedisSettings
from sqlalchemy import update

from app.config import settings
from app.core.workloads import (
    build_task_update_payload,
    cpu_bound_workload,
    io_bound_workload,
    task_channel,
)
from app.database import AsyncSessionLocal, Task, async_engine, init_db, utcnow
from app.schemas import ensure_utc
from app.ws_manager import _close_async_resource, in_memory_pubsub

logger = logging.getLogger(__name__)


async def _publish_arq_update(
    ctx: dict[str, Any],
    channel: str,
    payload: dict[str, Any],
) -> None:
    """Publish progress JSON to Redis Pub/Sub (or embedded bus in standalone mode)."""
    serialized = json.dumps(payload)
    if settings.EMBEDDED_MODE:
        in_memory_pubsub.publish(channel, serialized)
        return

    client: aioredis.Redis | None = ctx.get("pubsub_redis") or ctx.get("redis")
    if client is not None:
        await client.publish(channel, serialized)
    else:
        temp_client = aioredis.from_url(settings.REDIS_URL, decode_responses=True)
        try:
            await temp_client.publish(channel, serialized)
        finally:
            await _close_async_resource(temp_client)


async def run_arq_task(
    ctx: dict[str, Any],
    task_id: str,
    enqueued_at_iso: str | None = None,
    step_delay: float | None = None,
    cpu_iterations: int | None = None,
) -> dict[str, Any]:
    """
    Native async ARQ worker job executing shared I/O or CPU workloads while reporting
    live step-by-step latency metrics to PostgreSQL and Redis Pub/Sub.
    """
    task_uuid = uuid.UUID(str(task_id))
    channel = task_channel(str(task_uuid))

    async with AsyncSessionLocal() as db:
        task = await db.get(Task, task_uuid)
        if task is None:
            raise ValueError(f"ARQ worker could not find Task {task_id}")

        created_at = ensure_utc(task.created_at) or utcnow()
        enqueued_at = ensure_utc(task.enqueued_at)
        if enqueued_at is None:
            if enqueued_at_iso:
                enqueued_at = ensure_utc(datetime.fromisoformat(enqueued_at_iso))
            else:
                enqueued_at = created_at
        if enqueued_at < created_at:
            enqueued_at = created_at

        started_at = utcnow()
        if started_at < enqueued_at:
            started_at = enqueued_at

        workload_type = task.workload_type
        steps = task.steps

        task.enqueued_at = enqueued_at
        task.started_at = started_at
        task.status = "PROCESSING"
        task.progress = 0
        await db.commit()

        await _publish_arq_update(
            ctx,
            channel,
            build_task_update_payload(
                task_id=str(task_uuid),
                engine="arq",
                status="PROCESSING",
                progress=0,
                created_at=created_at,
                enqueued_at=enqueued_at,
                started_at=started_at,
                reference_time=started_at,
                workload_type=workload_type,
                steps=steps,
            ),
        )

        async def on_step(_step: int, progress: int) -> None:
            now = utcnow()
            await db.execute(
                update(Task).where(Task.id == task_uuid).values(progress=progress)
            )
            await db.commit()
            await _publish_arq_update(
                ctx,
                channel,
                build_task_update_payload(
                    task_id=str(task_uuid),
                    engine="arq",
                    status="PROCESSING",
                    progress=progress,
                    created_at=created_at,
                    enqueued_at=enqueued_at,
                    started_at=started_at,
                    reference_time=now,
                    workload_type=workload_type,
                    steps=steps,
                ),
            )

        try:
            if workload_type == "io":
                kwargs: dict[str, Any] = {"steps": steps, "on_step": on_step}
                if step_delay is not None:
                    kwargs["step_delay"] = step_delay
                result_data = await io_bound_workload(**kwargs)
            elif workload_type == "cpu":
                cpu_kwargs: dict[str, Any] = {
                    "steps": steps,
                    "seed": str(task_uuid),
                    "on_step": on_step,
                }
                if cpu_iterations is not None:
                    cpu_kwargs["iterations"] = cpu_iterations
                result_data = await cpu_bound_workload(**cpu_kwargs)
            else:
                raise ValueError(f"Unsupported workload_type: {workload_type}")

            completed_at = utcnow()
            if completed_at < started_at:
                completed_at = started_at

            # Commit terminal state to PostgreSQL BEFORE publishing COMPLETED on Pub/Sub
            await db.execute(
                update(Task)
                .where(Task.id == task_uuid)
                .values(
                    status="COMPLETED",
                    progress=100,
                    completed_at=completed_at,
                    result=result_data,
                )
            )
            await db.commit()

            await _publish_arq_update(
                ctx,
                channel,
                build_task_update_payload(
                    task_id=str(task_uuid),
                    engine="arq",
                    status="COMPLETED",
                    progress=100,
                    created_at=created_at,
                    enqueued_at=enqueued_at,
                    started_at=started_at,
                    reference_time=completed_at,
                    workload_type=workload_type,
                    steps=steps,
                    result=result_data,
                ),
            )
            return result_data

        except Exception as exc:
            await db.rollback()
            failed_at = utcnow()
            err_text = str(exc)
            await db.execute(
                update(Task)
                .where(Task.id == task_uuid)
                .values(
                    status="FAILED",
                    completed_at=failed_at,
                    error_message=err_text,
                )
            )
            await db.commit()

            await _publish_arq_update(
                ctx,
                channel,
                build_task_update_payload(
                    task_id=str(task_uuid),
                    engine="arq",
                    status="FAILED",
                    progress=task.progress,
                    created_at=created_at,
                    enqueued_at=enqueued_at,
                    started_at=started_at,
                    reference_time=failed_at,
                    workload_type=workload_type,
                    steps=steps,
                    error_message=err_text,
                ),
            )
            logger.exception("ARQ task %s failed", task_id)
            raise


async def startup(ctx: dict[str, Any]) -> None:
    """Initialize DB tables and dedicated Pub/Sub Redis connection on ARQ worker boot."""
    await init_db()
    if not settings.EMBEDDED_MODE:
        ctx["pubsub_redis"] = aioredis.from_url(settings.REDIS_URL, decode_responses=True)
    logger.info("ARQ worker started (max_jobs=%s)", settings.ARQ_MAX_JOBS)


async def shutdown(ctx: dict[str, Any]) -> None:
    """Cleanly release Pub/Sub Redis and SQLAlchemy async engine connections."""
    await _close_async_resource(ctx.get("pubsub_redis"))
    await async_engine.dispose()
    logger.info("ARQ worker shut down cleanly")


class WorkerSettings:
    """ARQ CLI entrypoint (`arq app.workers.arq_worker.WorkerSettings`)."""

    functions = [run_arq_task]
    on_startup = startup
    on_shutdown = shutdown
    redis_settings = RedisSettings.from_dsn(settings.REDIS_URL)
    max_jobs = settings.ARQ_MAX_JOBS
    job_timeout = 600
    keep_result = 300
