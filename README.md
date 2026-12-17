# ARQ vs Celery Real-Time Benchmark (`arq-vs-celery-benchmark`)

![CI](https://github.com/ethanddiaz/arq-vs-celery-benchmark/actions/workflows/ci.yml/badge.svg)
![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-38BDF8?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-Async%20%2B%20WebSockets-10B981?logo=fastapi&logoColor=white)
![Redis 7](https://img.shields.io/badge/Redis%207-Broker%20%2B%20Pub%2FSub-F43F5E?logo=redis&logoColor=white)
![PostgreSQL 16](https://img.shields.io/badge/PostgreSQL%2016-SQLAlchemy%202.0-336791?logo=postgresql&logoColor=white)
![Docker Compose](https://img.shields.io/badge/Docker-Compose%205%20Services-2496ED?logo=docker&logoColor=white)

A reproducible backend architecture lab designed to empirically benchmark **ARQ** (native single-process `asyncio` worker) vs **Celery** (`prefork` multi-process worker) in real time under identical workloads (**I/O-bound** vs **CPU-bound**), measuring end-to-end latency breakdowns (`enqueue_latency`, `queue_wait`, `execution_time`, `total_time`) and baseline memory footprint.

---

## Key Findings

Based on live console races across a 5-service Docker Compose environment:

| Scenario | ARQ (`asyncio`, 1 proc) | Celery (`prefork`, 4 procs) | Result |
| :--- | :---: | :---: | :--- |
| **Single I/O-Bound** (10 steps, 250 ms sleep) | `2,692.80 ms` | `2,629.04 ms` | Practically a tie (`-63.76 ms` / 2.4% faster for Celery) |
| **CPU-Bound** (10 steps, SHA-256 ×200k) | `1,606.51 ms` *(queue wait: 155.03 ms)* | `1,490.87 ms` *(queue wait: 5.40 ms)* | **Celery wins** (`-115.64 ms` / 7.2% faster) |
| **Concurrent I/O Burst ×8** | `3,026.49 ms` *(queue wait: 439.64 ms)* | `5,040.80 ms` *(queue wait: 2,478.59 ms)* | **ARQ wins** (`-2,014.31 ms` / 40.0% faster) |
| **Idle Memory Footprint** (`docker stats`) | `~61.61 MiB` | `~249.9 MiB` | **ARQ is ~4.06× lighter** |

### Architectural Takeaways
* **Choose ARQ** for high-concurrency, **I/O-bound** workloads (webhooks, external API calls, email dispatch, async database operations) where low RAM overhead matters.
* **Choose Celery (`prefork`)** for **CPU-bound** processing that benefits from true multi-core execution, or when you need complex task workflows (Canvas) and multi-broker support.

---

## Architecture

```mermaid
flowchart LR
    UI[Web Console / WebSocket Client] <-->|WS + REST| API[FastAPI Backend]
    API -->|Enqueue async job| REDIS[(Redis 7 / Pub/Sub)]
    REDIS --> ARQ[ARQ Worker<br/>asyncio - 1 process]
    REDIS --> CEL[Celery Worker<br/>prefork - 4 processes]
    ARQ -->|Progress events| REDIS
    CEL -->|Progress events| REDIS
    ARQ -->|Persist metrics| PG[(PostgreSQL 16)]
    CEL -->|Persist metrics| PG
```

### Services (Docker Compose)
1. **`api`** — FastAPI backend serving REST endpoints, WebSocket streaming, and the real-time benchmark UI.
2. **`arq-worker`** — Single-process native `asyncio` worker using `asyncpg`.
3. **`celery-worker`** — Classic `prefork` worker (4 processes) using `psycopg2`.
4. **`redis`** — Redis 7 serving as both task broker and Pub/Sub event bus for live progress updates.
5. **`postgres`** — PostgreSQL 16 storing completed benchmark runs and historical averages.

---

## Live Console Screenshots

| Single I/O-Bound (10 steps) | CPU-Bound (SHA-256 ×200k) | Concurrent I/O Burst (×8) |
| :---: | :---: | :---: |
| ![I/O Single](docs/screenshots/io-single.jpg) | ![CPU Bound](docs/screenshots/cpu-bound.jpg) | ![I/O Burst x8](docs/screenshots/io-burst-x8.jpg) |

---

## Quick Start

### 1. Clone the repository
```bash
git clone https://github.com/ethanddiaz/arq-vs-celery-benchmark.git
cd arq-vs-celery-benchmark
```

### 2. Start the stack with Docker Compose
```bash
docker compose up --build
```

### 3. Open the live console
Navigate to `http://localhost:8000` in your browser to:
* Run **Single I/O-Bound** or **CPU-Bound** races side by side.
* Trigger a **Concurrent Burst (×8)** to observe queue contention under load.
* Inspect historical averages persisted in PostgreSQL via `GET /metrics/summary`.

---

## Running Tests

The test suite runs automatically on every push via **GitHub Actions CI**. To run locally:

```bash
python -m pytest -v
```

---

## License

This project is open source and intended for educational and architectural benchmarking purposes.