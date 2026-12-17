# ARQ vs Celery Real-Time Benchmark (`arq-vs-celery-benchmark`)

![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-38BDF8?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-Async%20%2B%20WebSockets-10B981?logo=fastapi&logoColor=white)
![Redis 7](https://img.shields.io/badge/Redis%207-Broker%20%2B%20Pub%2FSub-F43F5E?logo=redis&logoColor=white)
![PostgreSQL 16](https://img.shields.io/badge/PostgreSQL%2016-SQLAlchemy%202.0-336791?logo=postgresql&logoColor=white)
![Docker Compose](https://img.shields.io/badge/Docker-Compose%205%20Services-2496ED?logo=docker&logoColor=white)

A reproducible backend architecture lab designed to empirically benchmark **ARQ** (native single-process `asyncio` worker) vs **Celery** (classic multiprocess `prefork` worker) in real time under identical workloads (**I/O-bound** vs **CPU-bound**), measuring latency breakdowns (`enqueue`, `queue_wait`, `execution`, `total`) and RAM footprint.

## System Architecture

```text
+-----------------------------------------------------------------------------------+
|                          Web Browser / CLI Benchmark                              |
|  - static/index.html (Side-by-side race + 2 simultaneous WebSockets)              |
|  - benchmarks/run_benchmark.py (httpx async -> console + benchmarks/results.csv)  |
+-------------------+---------------------------------------------+-----------------+
                    | HTTP REST (/tasks, /race, /metrics/summary) | WS (/ws/tasks/{id})
                    v                                             v
+-----------------------------------------------------------------------------------+
|                         api: FastAPI + Uvicorn (Async)                            |
|  - Creates Task (PENDING) in PostgreSQL via asyncpg                               |
|  - Enqueues job in Redis (ARQ Pool / Celery Broker) and records enqueued_at       |
|  - Subscribes WebSockets to Redis Pub/Sub channel `task_updates:{task_id}`        |
+----------------+----------------------------------+-------------------------------+
                 | SQL Async (asyncpg)              | Enqueue + Subscribe Pub/Sub
                 v                                  v
+----------------------------------+     +------------------------------------------+
|       db: PostgreSQL 16          |     |             redis: Redis 7               |
|  Table `tasks` (UUID, engine,    |     |  - ARQ Queue (`arq:queue`)               |
|  workload_type, UTC timestamps,  |     |  - Celery Queue (`celery` list)          |
|  status, progress, JSON result)  |     |  - Pub/Sub (`task_updates:{task_id}`)    |
+---------^----------------^-------+     +----------+---------------------+---------+
          |                |                        |                     |
  asyncpg |                | psycopg2 (sync)        | Pop + Publish       | Pop + Publish
          |                |                        v                     v
+---------+----------------+-------+     +----------+---------------------+---------+
|   worker_arq (Native Asyncio)    |     |    worker_celery (Prefork --concurrency=4)|
|  - 1 OS process / 1 event loop   |     |  - Master + 4 child processes (no GIL)   |
|  - max_jobs=100 coroutines       |     |  - SQL pool isolation after fork()       |
|  - asyncio.sleep / SHA-256 loop  |     |  - time.sleep / parallel SHA-256 loop    |
+----------------------------------+     +------------------------------------------+
```

## Quick Start & Running the Benchmark

### 1. Start the full stack with Docker Compose

```bash
docker compose up --build -d
```

Once `db` (PostgreSQL 16) and `redis` (Redis 7) pass their healthchecks, the following endpoints are available:
- **Real-Time Web Console:** http://localhost:8000
- **OpenAPI / Swagger Docs:** http://localhost:8000/docs
- **Infrastructure Healthcheck:** http://localhost:8000/health

### 2. Run the Concurrent CLI Benchmark

Run burst workloads locally (or inside the `api` container) and export results to `benchmarks/results.csv`:

```bash
# Case 1: 20 concurrent I/O-bound tasks per engine (20 ARQ + 20 Celery, 5 steps = 1.25s ideal I/O)
python benchmarks/run_benchmark.py --count 20 --workload io --steps 5

# Case 2: 15 concurrent CPU-bound tasks per engine (15 ARQ + 15 Celery, 5 steps x 200k SHA-256)
python benchmarks/run_benchmark.py --count 15 --workload cpu --steps 5
```

Or run directly inside the `api` container without installing local dependencies:

```bash
docker compose exec api python benchmarks/run_benchmark.py --count 20 --workload io --steps 5
docker compose exec api python benchmarks/run_benchmark.py --count 15 --workload cpu --steps 5
```

### 3. Measure Real RAM Consumption per Container

```bash
docker stats --no-stream benchmark_worker_arq benchmark_worker_celery benchmark_api benchmark_redis benchmark_db
```

---

## Empirical Benchmark Results

Real measurements captured on Docker Compose (`PostgreSQL 16`, `Redis 7`, `FastAPI`, `ARQ` single-process `asyncio`, `Celery` `prefork` with `concurrency=4`):

| Scenario / Metric | ARQ (`asyncio` 1 proc) | Celery (`prefork` 4 procs) | Difference / Winner |
| :--- | :---: | :---: | :---: |
| **Idle RAM (`docker stats --no-stream`)** | **61.61 MiB** | 249.9 MiB | **ARQ (~4.06× less RAM)** |
| **I/O-Bound (`count=20, steps=5`) — Avg Enqueue** | 92.24 ms | **47.29 ms** | **Celery (1.95× lower)** |
| **I/O-Bound (`count=20, steps=5`) — Avg Queue Wait** | **213.54 ms** | 2,516.38 ms | **ARQ (11.78× shorter wait)** |
| **I/O-Bound (`count=20, steps=5`) — Avg Execution** | 1,312.40 ms | **1,275.60 ms** | Near tie (~36.8 ms) |
| **I/O-Bound (`count=20, steps=5`) — Avg Total Time** | **1,618.17 ms** | 3,839.26 ms | **ARQ (2.37× faster)** |
| **I/O-Bound (`count=20, steps=5`) — P95 Total Time** | **1,645.70 ms** | 6,383.94 ms | **ARQ (3.88× lower P95)** |
| **I/O-Bound (`count=20, steps=5`) — Batch Wall Time** | **1,837.77 ms** | 6,580.50 ms | **ARQ (3.58× throughput)** |
| **CPU-Bound (`count=15, steps=5`) — Avg Enqueue** | 30.05 ms | **28.89 ms** | Near tie (~1.16 ms) |
| **CPU-Bound (`count=15, steps=5`) — Avg Queue Wait** | 2,368.80 ms | **1,406.35 ms** | **Celery (1.68× shorter wait)** |
| **CPU-Bound (`count=15, steps=5`) — Avg Execution** | 5,037.42 ms | **962.68 ms** | **Celery (5.23× faster)** |
| **CPU-Bound (`count=15, steps=5`) — Avg Total Time** | 7,436.27 ms | **2,397.92 ms** | **Celery (3.10× faster)** |
| **CPU-Bound (`count=15, steps=5`) — P95 Total Time** | 9,883.58 ms | **3,831.35 ms** | **Celery (2.58× lower P95)** |
| **CPU-Bound (`count=15, steps=5`) — Batch Wall Time** | 10,186.24 ms | **3,942.53 ms** | **Celery (2.58× throughput)** |

### Memory Footprint by Service (`docker stats --no-stream`)

| Service | Concurrency Model | RAM Usage | % RAM (11.6 GiB) | PIDs |
| :--- | :--- | :---: | :---: | :---: |
| `benchmark_worker_arq` | Single-process (native `asyncio`) | **61.61 MiB** | 0.52% | 3 |
| `benchmark_worker_celery` | `prefork` (1 main + 4 workers) | **249.9 MiB** | 2.10% | 5 |
| `benchmark_db` (PostgreSQL 16) | Database | 101.5 MiB | 0.85% | 43 |
| `benchmark_api` (FastAPI) | Async HTTP/WS Server | 79.44 MiB | 0.67% | 10 |
| `benchmark_redis` (Redis 7) | Broker & Pub/Sub | 5.383 MiB | 0.05% | 6 |

---

## REST & WebSocket API Reference

| Method | Endpoint | Status | Description |
| :--- | :--- | :---: | :--- |
| `GET` | `/` | `200` | Serves the real-time interactive console (`static/index.html`). |
| `GET` | `/health` | `200 / 503` | Verifies active connectivity to PostgreSQL and Redis. |
| `POST` | `/tasks` | `202` | Creates a `PENDING` task, enqueues it in `arq` or `celery`, and returns `TaskResponse`. |
| `POST` | `/race` | `202` | Dispatches the same workload simultaneously to ARQ and Celery (`{arq_task_id, celery_task_id}`). |
| `GET` | `/tasks/{task_id}` | `200 / 404` | Returns current status and millisecond metrics from PostgreSQL. |
| `GET` | `/metrics/summary` | `200` | Historical averages grouped by `engine` and `workload_type`. |
| `WS` | `/ws/tasks/{task_id}` | `101` | Emits initial DB snapshot + live Redis Pub/Sub stream until completion. |

---

## ARQ vs Celery: When to Choose Each?

### Key Takeaways

- **Choose ARQ** when your backend is already async with **FastAPI**, you use **Redis**, your tasks are primarily **I/O-bound** (webhooks, HTTP/LLM calls, emails, async DB writes), and you want massive concurrency with a minimal RAM footprint (**~4.06× less memory** and **3.58× higher I/O throughput** in our benchmark).
- **Choose Celery (`prefork`)** when you run heavy **CPU-bound** tasks (image/PDF processing, hashing, data crunching) that require true multi-core parallelism without hitting the GIL (**2.58× higher CPU throughput** and **5.23× faster execution** in our benchmark), need complex DAGs (**Canvas**: `chain`, `group`, `chord`), or require brokers like **RabbitMQ** or **Amazon SQS**.
- **Hybrid production pattern:** In large FastAPI systems, it is common to run ARQ for lightweight high-concurrency I/O tasks and Celery on a dedicated node solely for CPU-heavy jobs.

---

## Running Tests & Standalone Mode (No Docker / Free Tier)

The project includes a `pytest` suite and an optional embedded mode (`EMBEDDED_MODE=true`) using SQLite WAL + an in-memory Pub/Sub bus for CI/CD or zero-cost demos:

```bash
# Install dependencies
pip install -r requirements.txt

# Run the full test suite (REST, Workers, WebSockets, and CLI)
pytest -v

# Start standalone server (local demo / Render Free Tier):
uvicorn app:app --host 0.0.0.0 --port $PORT
```