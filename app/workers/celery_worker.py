from __future__ import annotations

import json
import logging
import os
import uuid
from datetime import datetime
from typing import Any

import redis as sync_redis
from celery import Celery
from celery.signals import worker_process_init, worker_process_shutdown
from sqlalchemy import update

from app.config import settings
from app.core.workloads import (
    build_task_update_payload,
    cpu_bound_workload_sync,
    io_bound_workload_sync,
    task_channel,
)
from app.database import SyncSessionLocal, Task, init_db_sync, sync_engine, utcnow
from app.schemas import ensure_utc
from app.ws_manager import in_memory_pubsub

logger = logging.getLogger(__name__)

celery_app = Celery(
    "arq_vs_celery_benchmark",
    broker=settings.REDIS_URL,
    backend=settings.REDIS_URL,
)

celery_app.conf.update(
    task_serializer="json",
    accept_content=["json"],
    result_serializer="json",
    timezone="UTC",
    enable_utc=True,
    worker_prefetch_multiplier=1,
    task_acks_late=False,
    broker_connection_retry_on_startup=True,
    result_expires=300,
)

_redis_client: sync_redis.Redis | None = None
_redis_client_pid: int | None = None


def _get_process_redis() -> sync_redis.Redis:
    """Return a fork-safe synchronous Redis client bound to the current OS PID."""
    global _redis_client, _redis_client_pid
    current_pid = os.getpid()
    if _redis_client is None or _redis_client_pid != current_pid:
        _redis_client = sync_redis.Redis.from_url(settings.REDIS_URL, decode_responses=True)
        _redis_client_pid = current_pid
    return _redis_client


@worker_process_init.connect
def _on_worker_process_init(**_kwargs: Any) -> None:
    """Dispose inherited SQLAlchemy DB pool sockets immediately after prefork."""
    global _redis_client, _redis_client_pid
    sync_engine.dispose()
    _redis_client = None
    _redis_client_pid = None
    try:
        init_db_sync()
    except Exception:
        pass


@worker_process_shutdown.connect
def _on_worker_process_shutdown(**_kwargs: Any) -> None:
    """Release per-process Redis and PostgreSQL handles cleanly on worker exit."""
    global _redis_client, _redis_client_pid
    if _redis_client is not None:
        try:
            _redis_client.close()
        except Exception:
            pass
    _redis_client = None
    _redis_client_pid = None
    sync_engine.dispose()


def _publish_celery_update(channel: str, payload: dict[str, Any]) -> None:
    """Publish progress JSON synchronously to Redis Pub/Sub (or embedded bus)."""
    serialized = json.dumps(payload)
    if settings.EMBEDDED_MODE:
        in_memory_pubsub.publish(channel, serialized)
        return
    client = _get_process_redis()
    client.publish(channel, serialized)


@celery_app.task(name="app.workers.celery_worker.run_celery_task")
def run_celery_task(
    task_id: str,
    enqueued_at_iso: str | None = None,
    step_delay: float | None = None,
    cpu_iterations: int | None = None,
) -> dict[str, Any]:
    """
    Classic synchronous Celery prefork worker task executing shared I/O or CPU workloads
    with zero asyncio event loop usage, updating PostgreSQL via psycopg2 and Redis Pub/Sub.
    """
    task_uuid = uuid.UUID(str(task_id))
    channel = task_channel(str(task_uuid))

    with SyncSessionLocal() as db:
        task = db.get(Task, task_uuid)
        if task is None:
            raise ValueError(f"Celery worker could not find Task {task_id}")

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
        db.commit()

        _publish_celery_update(
            channel,
            build_task_update_payload(
                task_id=str(task_uuid),
                engine="celery",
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

        def on_step(_step: int, progress: int) -> None:
            now = utcnow()
            db.execute(
                update(Task).where(Task.id == task_uuid).values(progress=progress)
            )
            db.commit()
            _publish_celery_update(
                channel,
                build_task_update_payload(
                    task_id=str(task_uuid),
                    engine="celery",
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
                result_data = io_bound_workload_sync(**kwargs)
            elif workload_type == "cpu":
                cpu_kwargs: dict[str, Any] = {
                    "steps": steps,
                    "seed": str(task_uuid),
                    "on_step": on_step,
                }
                if cpu_iterations is not None:
                    cpu_kwargs["iterations"] = cpu_iterations
                result_data = cpu_bound_workload_sync(**cpu_kwargs)
            else:
                raise ValueError(f"Unsupported workload_type: {workload_type}")

            completed_at = utcnow()
            if completed_at < started_at:
                completed_at = started_at

            # Commit terminal state to PostgreSQL BEFORE publishing COMPLETED on Pub/Sub
            db.execute(
                update(Task)
                .where(Task.id == task_uuid)
                .values(
                    status="COMPLETED",
                    progress=100,
                    completed_at=completed_at,
                    result=result_data,
                )
            )
            db.commit()

            _publish_celery_update(
                channel,
                build_task_update_payload(
                    task_id=str(task_uuid),
                    engine="celery",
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
            db.rollback()
            failed_at = utcnow()
            err_text = str(exc)
            db.execute(
                update(Task)
                .where(Task.id == task_uuid)
                .values(
                    status="FAILED",
                    completed_at=failed_at,
                    error_message=err_text,
                )
            )
            db.commit()

            _publish_celery_update(
                channel,
                build_task_update_payload(
                    task_id=str(task_uuid),
                    engine="celery",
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
            logger.exception("Celery task %s failed", task_id)
            raise
