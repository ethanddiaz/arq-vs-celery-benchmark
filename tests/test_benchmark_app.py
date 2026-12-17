from __future__ import annotations

import os
import tempfile
import time
import uuid
from pathlib import Path

# Configure isolated SQLite + embedded broker environment BEFORE importing app modules
TEST_DB_FILE = Path(tempfile.gettempdir()) / f"arq_vs_celery_test_{os.getpid()}.db"
os.environ["EMBEDDED_MODE"] = "true"
os.environ["DATABASE_URL"] = f"sqlite+aiosqlite:///{TEST_DB_FILE.as_posix()}"
os.environ["DATABASE_URL_SYNC"] = f"sqlite:///{TEST_DB_FILE.as_posix()}"

import json
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest
from fastapi.testclient import TestClient

from app.config import settings
from app.core.workloads import (
    build_task_update_payload,
    compute_step_progress,
    cpu_bound_workload,
    cpu_bound_workload_sync,
    io_bound_workload,
    io_bound_workload_sync,
    task_channel,
)
from app.database import Base, SyncSessionLocal, Task, init_db_sync, sync_engine, utcnow
from app.main import _enqueue_to_engine, app
from app.workers.arq_worker import WorkerSettings, _publish_arq_update, run_arq_task
from app.workers.celery_worker import _publish_celery_update, celery_app, run_celery_task
from benchmarks.run_benchmark import (
    compute_metric_stats,
    export_results_csv,
    format_console_table,
    percentile,
    run_benchmark,
)


@pytest.fixture(autouse=True)
def reset_database():
    """Ensure a clean database schema before each test."""
    Base.metadata.drop_all(bind=sync_engine)
    init_db_sync()
    yield


def teardown_module():
    sync_engine.dispose()
    for suffix in ("", "-wal", "-shm"):
        candidate = Path(f"{TEST_DB_FILE}{suffix}")
        if candidate.exists():
            try:
                candidate.unlink()
            except OSError:
                pass


@pytest.mark.asyncio
async def test_shared_workloads_async_and_sync():
    steps_seen_async: list[tuple[int, int]] = []

    async def async_cb(step: int, prog: int) -> None:
        steps_seen_async.append((step, prog))

    io_res = await io_bound_workload(steps=3, on_step=async_cb, step_delay=0.01)
    assert io_res["steps_completed"] == 3
    assert steps_seen_async == [(1, 33), (2, 67)]

    cpu_res = await cpu_bound_workload(steps=2, seed="t1", on_step=async_cb, iterations=500)
    assert cpu_res["total_hashes"] == 1000
    assert len(cpu_res["digest_sample"]) == 16

    steps_seen_sync: list[tuple[int, int]] = []
    io_sync_res = io_bound_workload_sync(
        steps=2,
        on_step=lambda s, p: steps_seen_sync.append((s, p)),
        step_delay=0.01,
    )
    assert io_sync_res["steps_completed"] == 2
    assert steps_seen_sync == [(1, 50)]

    cpu_sync_res = cpu_bound_workload_sync(steps=2, seed="t1", iterations=500)
    assert cpu_sync_res["digest_sample"] == cpu_res["digest_sample"]
    assert compute_step_progress(5, 10) == 50
    assert task_channel("abc") == "task_updates:abc"


def test_smoke_ui_and_health():
    with TestClient(app) as client:
        index_res = client.get("/")
        assert index_res.status_code == 200
        assert "Lanzar carrera (ARQ vs Celery)" in index_res.text
        assert "¿Cuándo gana ARQ vs cuándo gana Celery?" in index_res.text

        health_res = client.get("/health")
        assert health_res.status_code == 200
        assert health_res.headers.get("cache-control", "").startswith("no-store")
        body = health_res.json()
        assert body["status"] == "ok"
        assert body["database"] == "connected"


def test_create_task_and_404_handling():
    with TestClient(app) as client:
        missing_id = uuid.uuid4()
        not_found = client.get(f"/tasks/{missing_id}")
        assert not_found.status_code == 404

        invalid = client.post(
            "/tasks",
            json={"engine": "invalid_engine", "workload_type": "io", "steps": 2},
        )
        assert invalid.status_code == 422

        created = client.post(
            "/tasks",
            json={"engine": "arq", "workload_type": "io", "steps": 1},
        )
        assert created.status_code == 202
        payload = created.json()
        assert payload["engine"] == "arq"
        assert payload["enqueue_latency_ms"] is not None

        task_id = payload["id"]
        # Wait for the 1-step (250ms) job to complete
        deadline = time.time() + 5.0
        final_data = None
        while time.time() < deadline:
            poll = client.get(f"/tasks/{task_id}")
            assert poll.status_code == 200
            data = poll.json()
            if data["status"] == "COMPLETED":
                final_data = data
                break
            time.sleep(0.05)

        assert final_data is not None
        assert final_data["progress"] == 100
        assert final_data["execution_time_ms"] >= 200.0
        assert final_data["total_time_ms"] >= final_data["execution_time_ms"]


def test_race_websocket_streaming_and_metrics_summary():
    with TestClient(app) as client:
        race_res = client.post("/race", json={"workload_type": "io", "steps": 2})
        assert race_res.status_code == 202
        race_data = race_res.json()
        arq_id = race_data["arq_task_id"]
        celery_id = race_data["celery_task_id"]
        assert arq_id != celery_id

        # Stream both tasks via live WebSockets until COMPLETED
        for tid in (arq_id, celery_id):
            events = []
            with client.websocket_connect(f"/ws/tasks/{tid}") as ws:
                while True:
                    msg = ws.receive_json()
                    events.append(msg)
                    if msg.get("status") in ("COMPLETED", "FAILED"):
                        break
            assert len(events) >= 1
            assert events[-1]["status"] == "COMPLETED"
            assert events[-1]["progress"] == 100
            assert events[-1]["total_time_ms"] is not None

        # Verify missing task over WebSocket returns error payload cleanly
        with client.websocket_connect(f"/ws/tasks/{uuid.uuid4()}") as ws_missing:
            err_msg = ws_missing.receive_json()
            assert "error" in err_msg

        # Verify GET /metrics/summary groups both engines properly
        summary_res = client.get("/metrics/summary")
        assert summary_res.status_code == 200
        summary_body = summary_res.json()
        assert summary_body["total_completed"] == 2
        engines = {item["engine"] for item in summary_body["summary"]}
        assert engines == {"arq", "celery"}


def test_celery_worker_failure_recording():
    bad_task_id = uuid.uuid4()
    with SyncSessionLocal() as db:
        t = Task(
            id=bad_task_id,
            engine="celery",
            workload_type="unsupported_type",
            steps=2,
            status="PENDING",
            progress=0,
            created_at=utcnow(),
        )
        db.add(t)
        db.commit()

    with pytest.raises(ValueError, match="Unsupported workload_type"):
        run_celery_task(str(bad_task_id))

    with SyncSessionLocal() as db:
        failed_record = db.get(Task, bad_task_id)
        assert failed_record is not None
        assert failed_record.status == "FAILED"
        assert "Unsupported workload_type" in (failed_record.error_message or "")


def test_benchmark_cli_statistics_and_csv_export(tmp_path: Path):
    samples = [10.0, 20.0, 30.0, 40.0, 100.0]
    stats = compute_metric_stats(samples)
    assert stats["min"] == 10.0
    assert stats["avg"] == 40.0
    assert stats["max"] == 100.0
    assert percentile(sorted(samples), 95.0) == 88.0

    now = utcnow()
    payload = build_task_update_payload(
        task_id="123",
        engine="arq",
        status="COMPLETED",
        progress=100,
        created_at=now,
        enqueued_at=now,
        started_at=now,
        reference_time=now,
    )
    assert payload["total_time_ms"] == 0.0

    csv_file = tmp_path / "results.csv"
    export_results_csv(
        csv_file,
        [
            {
                "id": "uuid-1",
                "engine": "arq",
                "workload_type": "io",
                "steps": 5,
                "status": "COMPLETED",
                "enqueue_latency_ms": 1.2,
                "queue_wait_ms": 3.4,
                "execution_time_ms": 1250.0,
                "total_time_ms": 1254.6,
            }
        ],
        {"arq": 1260.0},
    )
    assert csv_file.exists()
    content = csv_file.read_text(encoding="utf-8")
    assert "uuid-1,arq,io,5,COMPLETED" in content

    rendered = format_console_table(
        [
            {
                "engine": "arq",
                "workload": "io",
                "metric": "total_time",
                "count": 20,
                "min_ms": 1251.0,
                "avg_ms": 1255.4,
                "p95_ms": 1260.2,
                "max_ms": 1262.0,
                "batch_wall_ms": 1270.5,
            }
        ]
    )
    assert "ARQ" in rendered
    assert "total_time" in rendered


@pytest.mark.asyncio
async def test_production_redis_arq_celery_dispatch_and_pubsub_paths(monkeypatch):
    """Verify non-embedded Docker Compose code paths for ARQ pool, Celery broker, and Redis Pub/Sub."""
    assert run_arq_task in WorkerSettings.functions
    assert "app.workers.celery_worker.run_celery_task" in celery_app.tasks

    monkeypatch.setattr(settings, "EMBEDDED_MODE", False)

    # 1. Verify ARQ enqueue_job and Celery apply_async dispatch
    fake_app = MagicMock()
    fake_arq_pool = AsyncMock()
    fake_app.state.arq_pool = fake_arq_pool

    await _enqueue_to_engine(fake_app, "arq", "task-123", "2026-01-01T00:00:00+00:00")
    fake_arq_pool.enqueue_job.assert_awaited_once_with(
        "run_arq_task",
        "task-123",
        "2026-01-01T00:00:00+00:00",
        _job_id="arq-task-123",
    )

    with patch.object(run_celery_task, "apply_async") as mock_apply:
        await _enqueue_to_engine(fake_app, "celery", "task-456", "2026-01-01T00:00:00+00:00")
        mock_apply.assert_called_once_with(
            args=["task-456", "2026-01-01T00:00:00+00:00"],
            task_id="celery-task-456",
        )

    # 2. Verify ARQ async Redis Pub/Sub publish and Celery sync Redis Pub/Sub publish
    fake_async_redis = AsyncMock()
    await _publish_arq_update(
        {"pubsub_redis": fake_async_redis},
        "task_updates:task-123",
        {"status": "PROCESSING", "progress": 50},
    )
    fake_async_redis.publish.assert_awaited_once()

    fake_sync_redis = MagicMock()
    with patch("app.workers.celery_worker._get_process_redis", return_value=fake_sync_redis):
        _publish_celery_update("task_updates:task-456", {"status": "COMPLETED", "progress": 100})
        fake_sync_redis.publish.assert_called_once()


def test_production_redis_pubsub_websocket_stream(monkeypatch):
    """Verify WebSocket Redis Pub/Sub subscribe -> initial DB state -> message stream -> unsubscribe."""
    tid = uuid.uuid4()
    with SyncSessionLocal() as db:
        db.add(
            Task(
                id=tid,
                engine="arq",
                workload_type="io",
                steps=2,
                status="PROCESSING",
                progress=50,
                created_at=utcnow(),
                enqueued_at=utcnow(),
                started_at=utcnow(),
            )
        )
        db.commit()

    fake_pubsub = AsyncMock()
    completed_event = json.dumps(
        {
            "task_id": str(tid),
            "engine": "arq",
            "status": "COMPLETED",
            "progress": 100,
            "enqueue_latency_ms": 1.1,
            "queue_wait_ms": 2.2,
            "execution_time_ms": 500.0,
            "total_time_ms": 503.3,
        }
    )
    fake_pubsub.get_message = AsyncMock(
        return_value={"type": "message", "data": completed_event}
    )
    fake_redis_client = MagicMock()
    fake_redis_client.pubsub.return_value = fake_pubsub
    fake_redis_client.ping = AsyncMock(return_value=True)
    fake_redis_client.aclose = AsyncMock()

    with TestClient(app) as client:
        monkeypatch.setattr(settings, "EMBEDDED_MODE", False)
        app.state.redis = fake_redis_client

        with client.websocket_connect(f"/ws/tasks/{tid}") as ws:
            initial = ws.receive_json()
            assert initial["status"] == "PROCESSING"
            assert initial["progress"] == 50

            final = ws.receive_json()
            assert final["status"] == "COMPLETED"
            assert final["progress"] == 100

        fake_pubsub.subscribe.assert_awaited_once_with(f"task_updates:{tid}")
        fake_pubsub.unsubscribe.assert_awaited_once_with(f"task_updates:{tid}")
        fake_pubsub.aclose.assert_awaited_once()


@pytest.mark.asyncio
async def test_end_to_end_cli_benchmark_runner(tmp_path: Path):
    """Run benchmarks/run_benchmark.py end-to-end against ASGI app and verify CSV generation."""
    app.state.bg_tasks = set()
    from concurrent.futures import ThreadPoolExecutor

    app.state.embedded_executor = ThreadPoolExecutor(max_workers=4)
    csv_out = tmp_path / "e2e_results.csv"
    try:
        transport = httpx.ASGITransport(app=app)
        report = await run_benchmark(
            count=2,
            workload="io",
            steps=1,
            base_url="http://testserver",
            csv_output=csv_out,
            poll_interval=0.05,
            transport=transport,
        )
        assert csv_out.exists()
        lines = csv_out.read_text(encoding="utf-8").strip().splitlines()
        # 1 header + 2 ARQ + 2 Celery = 5 lines
        assert len(lines) == 5
        assert report["winner"] in ("arq", "celery")
    finally:
        app.state.embedded_executor.shutdown(wait=False)

