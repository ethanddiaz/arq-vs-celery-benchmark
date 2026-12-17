from __future__ import annotations

import asyncio
import json
import logging
import threading
import uuid
from typing import Any

import redis.asyncio as aioredis
from fastapi import WebSocket, WebSocketDisconnect
from sqlalchemy import select

from app.config import settings
from app.core.workloads import build_task_update_payload, task_channel
from app.database import AsyncSessionLocal, Task

logger = logging.getLogger(__name__)

TERMINAL_STATUSES = {"COMPLETED", "FAILED"}


async def _close_async_resource(resource: Any) -> None:
    """Safely close redis/pubsub handles across redis-py 5.x releases."""
    if resource is None:
        return
    try:
        if hasattr(resource, "aclose"):
            await resource.aclose()
        elif hasattr(resource, "close"):
            res = resource.close()
            if asyncio.iscoroutine(res):
                await res
    except Exception:
        pass


class InMemoryPubSubBus:
    """Thread-safe in-memory Pub/Sub fallback used only when EMBEDDED_MODE=True."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._subscribers: dict[str, list[tuple[asyncio.AbstractEventLoop, asyncio.Queue[str]]]] = {}

    def subscribe(self, channel: str) -> tuple[asyncio.AbstractEventLoop, asyncio.Queue[str]]:
        loop = asyncio.get_running_loop()
        queue: asyncio.Queue[str] = asyncio.Queue()
        with self._lock:
            self._subscribers.setdefault(channel, []).append((loop, queue))
        return loop, queue

    def unsubscribe(
        self,
        channel: str,
        subscriber: tuple[asyncio.AbstractEventLoop, asyncio.Queue[str]],
    ) -> None:
        with self._lock:
            subs = self._subscribers.get(channel, [])
            if subscriber in subs:
                subs.remove(subscriber)
            if not subs and channel in self._subscribers:
                self._subscribers.pop(channel, None)

    def publish(self, channel: str, message: str) -> None:
        with self._lock:
            targets = list(self._subscribers.get(channel, []))
        for loop, queue in targets:
            try:
                loop.call_soon_threadsafe(queue.put_nowait, message)
            except RuntimeError:
                pass


in_memory_pubsub = InMemoryPubSubBus()


def serialize_task_snapshot(task: Task) -> dict[str, Any]:
    """Convert an ORM Task record into a WebSocket event payload."""
    ref_time = task.completed_at
    return build_task_update_payload(
        task_id=str(task.id),
        engine=task.engine,
        status=task.status,
        progress=task.progress,
        created_at=task.created_at,
        enqueued_at=task.enqueued_at,
        started_at=task.started_at,
        reference_time=ref_time,
        workload_type=task.workload_type,
        steps=task.steps,
        result=task.result,
        error_message=task.error_message,
    )


async def _fetch_task_snapshot(task_uuid: uuid.UUID) -> dict[str, Any] | None:
    async with AsyncSessionLocal() as db:
        result = await db.execute(select(Task).where(Task.id == task_uuid))
        task = result.scalar_one_or_none()
        if task is None:
            return None
        return serialize_task_snapshot(task)


async def stream_task_updates_ws(
    websocket: WebSocket,
    task_uuid: uuid.UUID,
    redis_client: aioredis.Redis | None = None,
) -> None:
    """
    Accept WebSocket, subscribe to task_updates:{task_id} BEFORE reading initial DB state
    (preventing missed completion events), stream live progress, and close cleanly on
    COMPLETED or FAILED.
    """
    await websocket.accept()
    channel = task_channel(str(task_uuid))

    if settings.EMBEDDED_MODE:
        await _stream_embedded_ws(websocket, task_uuid, channel)
        return

    owns_client = False
    client = redis_client
    if client is None:
        client = aioredis.from_url(settings.REDIS_URL, decode_responses=True)
        owns_client = True

    pubsub = client.pubsub()
    subscribed = False

    try:
        # 1. Subscribe first so no events published right after DB read are lost
        await pubsub.subscribe(channel)
        subscribed = True

        # 2. Emit initial state from PostgreSQL
        snapshot = await _fetch_task_snapshot(task_uuid)
        if snapshot is None:
            await websocket.send_json({"error": "Task not found", "task_id": str(task_uuid)})
            await websocket.close(code=1008)
            return

        await websocket.send_json(snapshot)
        if snapshot["status"] in TERMINAL_STATUSES:
            await websocket.close(code=1000)
            return

        # 3. Stream live Pub/Sub events until COMPLETED or FAILED
        idle_ticks = 0
        while True:
            message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
            if message is not None and message.get("type") == "message":
                idle_ticks = 0
                raw_data = message.get("data")
                if isinstance(raw_data, bytes):
                    raw_data = raw_data.decode("utf-8")
                payload = json.loads(raw_data) if isinstance(raw_data, str) else raw_data
                await websocket.send_json(payload)

                if payload.get("status") in TERMINAL_STATUSES:
                    await websocket.close(code=1000)
                    break
            else:
                idle_ticks += 1
                # Fallback consistency check every 3s in case a worker finished quietly
                if idle_ticks >= 3:
                    idle_ticks = 0
                    latest = await _fetch_task_snapshot(task_uuid)
                    if latest and latest["status"] in TERMINAL_STATUSES:
                        await websocket.send_json(latest)
                        await websocket.close(code=1000)
                        break

    except WebSocketDisconnect:
        logger.debug("WebSocket client disconnected from %s", channel)
    except Exception as exc:
        logger.warning("WebSocket stream error on %s: %s", channel, exc)
        try:
            await websocket.close(code=1011)
        except Exception:
            pass
    finally:
        if subscribed:
            try:
                await pubsub.unsubscribe(channel)
            except Exception:
                pass
        await _close_async_resource(pubsub)
        if owns_client:
            await _close_async_resource(client)


async def _stream_embedded_ws(
    websocket: WebSocket,
    task_uuid: uuid.UUID,
    channel: str,
) -> None:
    """Embedded in-memory Pub/Sub streaming loop when EMBEDDED_MODE=True."""
    subscriber = in_memory_pubsub.subscribe(channel)
    _, queue = subscriber
    try:
        snapshot = await _fetch_task_snapshot(task_uuid)
        if snapshot is None:
            await websocket.send_json({"error": "Task not found", "task_id": str(task_uuid)})
            await websocket.close(code=1008)
            return

        await websocket.send_json(snapshot)
        if snapshot["status"] in TERMINAL_STATUSES:
            await websocket.close(code=1000)
            return

        while True:
            try:
                raw_data = await asyncio.wait_for(queue.get(), timeout=1.5)
                payload = json.loads(raw_data)
                await websocket.send_json(payload)
                if payload.get("status") in TERMINAL_STATUSES:
                    await websocket.close(code=1000)
                    break
            except asyncio.TimeoutError:
                latest = await _fetch_task_snapshot(task_uuid)
                if latest and latest["status"] in TERMINAL_STATUSES:
                    await websocket.send_json(latest)
                    await websocket.close(code=1000)
                    break
    except WebSocketDisconnect:
        pass
    finally:
        in_memory_pubsub.unsubscribe(channel, subscriber)
