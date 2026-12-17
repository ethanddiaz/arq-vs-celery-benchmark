from __future__ import annotations

import asyncio
import logging
import uuid
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import redis.asyncio as aioredis
from arq import create_pool
from arq.connections import RedisSettings
from fastapi import Depends, FastAPI, HTTPException, Request, Response, WebSocket, status
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from sqlalchemy import func, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import BASE_DIR, settings
from app.database import (
    AsyncSessionLocal,
    Task,
    async_engine,
    get_async_db,
    init_db,
    init_db_sync,
    sync_engine,
    utcnow,
)
from app.schemas import (
    MetricsGroupSummary,
    MetricsSummaryResponse,
    RaceCreate,
    RaceResponse,
    TaskCreate,
    TaskResponse,
    compute_delta_ms,
)
from app.workers.arq_worker import run_arq_task
from app.workers.celery_worker import run_celery_task
from app.ws_manager import _close_async_resource, stream_task_updates_ws

logger = logging.getLogger(__name__)

STATIC_DIR = BASE_DIR / "static"
INDEX_HTML_PATH = STATIC_DIR / "index.html"


@asynccontextmanager
async def lifespan(fastapi_app: FastAPI):
    """Initialize DB tables, Redis client, and ARQ pool on startup; tear down cleanly."""
    await init_db()
    if settings.EMBEDDED_MODE:
        init_db_sync()
        fastapi_app.state.redis = None
        fastapi_app.state.arq_pool = None
        fastapi_app.state.embedded_executor = ThreadPoolExecutor(
            max_workers=settings.CELERY_CONCURRENCY,
            thread_name_prefix="celery-prefork-sim",
        )
        fastapi_app.state.bg_tasks = set()
    else:
        fastapi_app.state.redis = aioredis.from_url(
            settings.REDIS_URL,
            decode_responses=True,
        )
        fastapi_app.state.arq_pool = await create_pool(
            RedisSettings.from_dsn(settings.REDIS_URL)
        )
        fastapi_app.state.embedded_executor = None
        fastapi_app.state.bg_tasks = set()

    try:
        yield
    finally:
        bg_tasks: set[asyncio.Task[Any]] = getattr(fastapi_app.state, "bg_tasks", set())
        for pending in list(bg_tasks):
            if not pending.done():
                pending.cancel()
        if bg_tasks:
            await asyncio.gather(*bg_tasks, return_exceptions=True)

        executor: ThreadPoolExecutor | None = getattr(
            fastapi_app.state, "embedded_executor", None
        )
        if executor is not None:
            executor.shutdown(wait=False, cancel_futures=True)

        await _close_async_resource(getattr(fastapi_app.state, "arq_pool", None))
        await _close_async_resource(getattr(fastapi_app.state, "redis", None))
        await async_engine.dispose()
        sync_engine.dispose()


app = FastAPI(
    title=settings.APP_NAME,
    version=settings.APP_VERSION,
    description=(
        "Real-time performance, latency, and memory benchmark comparing ARQ (native asyncio) "
        "vs Celery (classic prefork) over identical I/O-bound and CPU-bound workloads."
    ),
    lifespan=lifespan,
)

if STATIC_DIR.exists():
    app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


@app.middleware("http")
async def add_no_store_headers(request: Request, call_next):
    """Ensure browsers and clients never serve stale JSON responses."""
    response: Response = await call_next(request)
    if request.url.path != "/" and not request.url.path.startswith("/static"):
        response.headers["Cache-Control"] = "no-store, no-cache, must-revalidate, max-age=0"
        response.headers["Pragma"] = "no-cache"
    return response


async def _enqueue_to_engine(
    request_app: FastAPI,
    engine_name: str,
    task_id: str,
    enqueued_iso: str,
) -> None:
    """Dispatch job to ARQ async Redis queue or Celery Redis broker."""
    if settings.EMBEDDED_MODE:
        if engine_name == "arq":
            bg_task = asyncio.create_task(run_arq_task({}, task_id, enqueued_iso))
            request_app.state.bg_tasks.add(bg_task)
            bg_task.add_done_callback(request_app.state.bg_tasks.discard)
        else:
            loop = asyncio.get_running_loop()
            executor = request_app.state.embedded_executor
            fut = loop.run_in_executor(executor, run_celery_task, task_id, enqueued_iso)
            wrapped = asyncio.ensure_future(fut)
            request_app.state.bg_tasks.add(wrapped)
            wrapped.add_done_callback(request_app.state.bg_tasks.discard)
        return

    if engine_name == "arq":
        arq_pool = getattr(request_app.state, "arq_pool", None)
        if arq_pool is None:
            arq_pool = await create_pool(RedisSettings.from_dsn(settings.REDIS_URL))
            request_app.state.arq_pool = arq_pool
        await arq_pool.enqueue_job(
            "run_arq_task",
            task_id,
            enqueued_iso,
            _job_id=f"arq-{task_id}",
        )
    elif engine_name == "celery":
        await asyncio.to_thread(
            run_celery_task.apply_async,
            args=[task_id, enqueued_iso],
            task_id=f"celery-{task_id}",
        )
    else:
        raise ValueError(f"Unsupported engine: {engine_name}")


async def _create_and_enqueue_task(
    request_app: FastAPI,
    payload: TaskCreate,
) -> TaskResponse:
    """Persist PENDING task in PostgreSQL, enqueue to broker, and stamp enqueued_at."""
    async with AsyncSessionLocal() as db:
        created_at = utcnow()
        task = Task(
            id=uuid.uuid4(),
            engine=payload.engine,
            workload_type=payload.workload_type,
            steps=payload.steps,
            status="PENDING",
            progress=0,
            created_at=created_at,
        )
        db.add(task)
        await db.commit()

        enqueue_attempt_ts = utcnow()
        await _enqueue_to_engine(
            request_app=request_app,
            engine_name=payload.engine,
            task_id=str(task.id),
            enqueued_iso=enqueue_attempt_ts.isoformat(),
        )
        enqueued_at = utcnow()

        # Targeted update prevents overwriting status/started_at if a fast worker already started
        await db.execute(
            update(Task)
            .where(Task.id == task.id, Task.enqueued_at.is_(None))
            .values(enqueued_at=enqueued_at)
        )
        await db.commit()
        await db.refresh(task)
        return TaskResponse.model_validate(task)


@app.get("/", include_in_schema=False)
async def serve_index() -> FileResponse:
    """Serve the real-time ARQ vs Celery benchmark dashboard."""
    if not INDEX_HTML_PATH.exists():
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Frontend static/index.html not found",
        )
    return FileResponse(str(INDEX_HTML_PATH))


@app.get("/health", tags=["System"])
async def health_check(
    request: Request,
    db: AsyncSession = Depends(get_async_db),
) -> JSONResponse:
    """Verify live connectivity to PostgreSQL and Redis."""
    db_status = "disconnected"
    redis_status = "disconnected"
    healthy = True

    try:
        await db.execute(text("SELECT 1"))
        db_status = "connected"
    except Exception as exc:
        healthy = False
        db_status = f"error: {exc}"

    if settings.EMBEDDED_MODE:
        redis_status = "embedded_in_memory"
    else:
        try:
            redis_client: aioredis.Redis | None = getattr(request.app.state, "redis", None)
            if redis_client is None:
                temp = aioredis.from_url(settings.REDIS_URL, decode_responses=True)
                try:
                    await temp.ping()
                finally:
                    await _close_async_resource(temp)
            else:
                await redis_client.ping()
            redis_status = "connected"
        except Exception as exc:
            healthy = False
            redis_status = f"error: {exc}"

    code = status.HTTP_200_OK if healthy else status.HTTP_503_SERVICE_UNAVAILABLE
    return JSONResponse(
        status_code=code,
        content={
            "status": "ok" if healthy else "degraded",
            "database": db_status,
            "redis": redis_status,
            "embedded_mode": settings.EMBEDDED_MODE,
        },
    )


@app.post(
    "/tasks",
    response_model=TaskResponse,
    status_code=status.HTTP_202_ACCEPTED,
    tags=["Tasks"],
)
async def create_task(payload: TaskCreate, request: Request) -> TaskResponse:
    """Create a PENDING task record, enqueue it in ARQ or Celery, and return 202 Accepted."""
    return await _create_and_enqueue_task(request.app, payload)


@app.post(
    "/race",
    response_model=RaceResponse,
    status_code=status.HTTP_202_ACCEPTED,
    tags=["Race"],
)
async def launch_race(payload: RaceCreate, request: Request) -> RaceResponse:
    """Simultaneously dispatch identical workloads to ARQ and Celery."""
    arq_req = TaskCreate(
        engine="arq",
        workload_type=payload.workload_type,
        steps=payload.steps,
    )
    celery_req = TaskCreate(
        engine="celery",
        workload_type=payload.workload_type,
        steps=payload.steps,
    )
    arq_task, celery_task = await asyncio.gather(
        _create_and_enqueue_task(request.app, arq_req),
        _create_and_enqueue_task(request.app, celery_req),
    )
    return RaceResponse(
        arq_task_id=arq_task.id,
        celery_task_id=celery_task.id,
        workload_type=payload.workload_type,
        steps=payload.steps,
    )


@app.get(
    "/tasks/{task_id}",
    response_model=TaskResponse,
    tags=["Tasks"],
)
async def get_task(
    task_id: uuid.UUID,
    db: AsyncSession = Depends(get_async_db),
) -> TaskResponse:
    """Fetch current task status and millisecond latency breakdown from PostgreSQL."""
    task = await db.get(Task, task_id)
    if task is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Task {task_id} not found",
        )
    return TaskResponse.model_validate(task)


@app.get(
    "/metrics/summary",
    response_model=MetricsSummaryResponse,
    tags=["Metrics"],
)
async def get_metrics_summary(
    db: AsyncSession = Depends(get_async_db),
) -> MetricsSummaryResponse:
    """Return average latency breakdowns grouped by engine and workload_type."""
    dialect_name = db.bind.dialect.name if db.bind is not None else async_engine.dialect.name

    if dialect_name == "postgresql":
        stmt = (
            select(
                Task.engine,
                Task.workload_type,
                func.count(Task.id).label("total_completed"),
                func.avg(
                    func.extract("epoch", Task.enqueued_at - Task.created_at) * 1000.0
                ).label("enqueue_ms"),
                func.avg(
                    func.extract("epoch", Task.started_at - Task.enqueued_at) * 1000.0
                ).label("wait_ms"),
                func.avg(
                    func.extract("epoch", Task.completed_at - Task.started_at) * 1000.0
                ).label("exec_ms"),
                func.avg(
                    func.extract("epoch", Task.completed_at - Task.created_at) * 1000.0
                ).label("total_ms"),
            )
            .where(
                Task.status == "COMPLETED",
                Task.enqueued_at.is_not(None),
                Task.started_at.is_not(None),
                Task.completed_at.is_not(None),
            )
            .group_by(Task.engine, Task.workload_type)
            .order_by(Task.workload_type.asc(), Task.engine.asc())
        )
        rows = (await db.execute(stmt)).all()
        items: list[MetricsGroupSummary] = []
        overall_completed = 0
        for row in rows:
            count = int(row.total_completed or 0)
            overall_completed += count
            items.append(
                MetricsGroupSummary(
                    engine=row.engine,
                    workload_type=row.workload_type,
                    total_completed=count,
                    enqueue_latency_ms=round(max(0.0, float(row.enqueue_ms or 0.0)), 2),
                    queue_wait_ms=round(max(0.0, float(row.wait_ms or 0.0)), 2),
                    execution_time_ms=round(max(0.0, float(row.exec_ms or 0.0)), 2),
                    total_time_ms=round(max(0.0, float(row.total_ms or 0.0)), 2),
                )
            )
        return MetricsSummaryResponse(summary=items, total_completed=overall_completed)

    # Portable fallback for SQLite during unit tests or standalone embedded mode
    stmt_fallback = select(
        Task.engine,
        Task.workload_type,
        Task.created_at,
        Task.enqueued_at,
        Task.started_at,
        Task.completed_at,
    ).where(
        Task.status == "COMPLETED",
        Task.enqueued_at.is_not(None),
        Task.started_at.is_not(None),
        Task.completed_at.is_not(None),
    )
    records = (await db.execute(stmt_fallback)).all()
    buckets: dict[tuple[str, str], list[tuple[float, float, float, float]]] = defaultdict(list)

    for eng, wtype, c_at, e_at, s_at, comp_at in records:
        enq = compute_delta_ms(e_at, c_at) or 0.0
        wait = compute_delta_ms(s_at, e_at) or 0.0
        exe = compute_delta_ms(comp_at, s_at) or 0.0
        tot = compute_delta_ms(comp_at, c_at) or 0.0
        buckets[(eng, wtype)].append((enq, wait, exe, tot))

    items = []
    overall_completed = 0
    for (eng, wtype) in sorted(buckets.keys(), key=lambda k: (k[1], k[0])):
        samples = buckets[(eng, wtype)]
        n = len(samples)
        overall_completed += n
        items.append(
            MetricsGroupSummary(
                engine=eng,
                workload_type=wtype,
                total_completed=n,
                enqueue_latency_ms=round(sum(x[0] for x in samples) / n, 2),
                queue_wait_ms=round(sum(x[1] for x in samples) / n, 2),
                execution_time_ms=round(sum(x[2] for x in samples) / n, 2),
                total_time_ms=round(sum(x[3] for x in samples) / n, 2),
            )
        )
    return MetricsSummaryResponse(summary=items, total_completed=overall_completed)


@app.websocket("/ws/tasks/{task_id}")
async def task_updates_websocket(websocket: WebSocket, task_id: uuid.UUID) -> None:
    """Stream initial DB state followed by live Redis Pub/Sub task_updates:{task_id}."""
    redis_client: aioredis.Redis | None = getattr(websocket.app.state, "redis", None)
    await stream_task_updates_ws(
        websocket=websocket,
        task_uuid=task_id,
        redis_client=redis_client,
    )
