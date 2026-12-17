# ARQ vs Celery Real-Time Benchmark (`arq-vs-celery-benchmark`)

![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-38BDF8?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-Async%20%2B%20WebSockets-10B981?logo=fastapi&logoColor=white)
![Redis 7](https://img.shields.io/badge/Redis%207-Broker%20%2B%20Pub%2FSub-F43F5E?logo=redis&logoColor=white)
![PostgreSQL 16](https://img.shields.io/badge/PostgreSQL%2016-SQLAlchemy%202.0-336791?logo=postgresql&logoColor=white)
![Docker Compose](https://img.shields.io/badge/Docker-Compose%205%20Services-2496ED?logo=docker&logoColor=white)

Laboratorio reproducible de arquitectura backend diseñado para medir empíricamente, en tiempo real y bajo exactamente la misma carga de trabajo (**I/O-bound** vs **CPU-bound**), el rendimiento, desglose de latencias (`enqueue`, `queue_wait`, `execution`, `total`) y huella de memoria RAM entre **ARQ** (worker nativo `asyncio` en un solo proceso) y **Celery** (worker clásico `prefork` multiproceso).

---

## Arquitectura del Sistema

```text
+-----------------------------------------------------------------------------------+
|                        Navegador Web / CLI Benchmark                              |
|  - static/index.html (Carrera lado a lado + 2 WebSockets simultáneos)             |
|  - benchmarks/run_benchmark.py (httpx async -> consola + benchmarks/results.csv)  |
+-------------------+---------------------------------------------+-----------------+
                    | HTTP REST (/tasks, /race, /metrics/summary) | WS (/ws/tasks/{id})
                    v                                             v
+-----------------------------------------------------------------------------------+
|                         api: FastAPI + Uvicorn (Async)                            |
|  - Crea Task (PENDING) en PostgreSQL via asyncpg                                  |
|  - Encola job en Redis (ARQ Pool / Celery Broker) y registra enqueued_at          |
|  - Suscribe WebSockets al canal Redis Pub/Sub `task_updates:{task_id}`            |
+----------------+----------------------------------+-------------------------------+
                 | SQL Async (asyncpg)              | Enqueue + Subscribe Pub/Sub
                 v                                  v
+----------------------------------+     +------------------------------------------+
|       db: PostgreSQL 16          |     |             redis: Redis 7               |
|  Tabla `tasks` (UUID, engine,    |     |  - Cola ARQ (`arq:queue`)                |
|  workload_type, timestamps UTC,  |     |  - Cola Celery (`celery` list)           |
|  status, progress, JSON result)  |     |  - Pub/Sub (`task_updates:{task_id}`)    |
+---------^----------------^-------+     +----------+---------------------+---------+
          |                |                        |                     |
  asyncpg |                | psycopg2 (sync)        | Pop + Publish       | Pop + Publish
          |                |                        v                     v
+---------+----------------+-------+     +----------+---------------------+---------+
|   worker_arq (Asyncio Nativo)    |     |    worker_celery (Prefork --concurrency=4)|
|  - 1 proceso OS / 1 event loop   |     |  - Master + 4 procesos hijos (sin GIL)   |
|  - max_jobs=100 corrutinas       |     |  - Aislamiento de pool SQL tras fork()   |
|  - asyncio.sleep / SHA-256 loop  |     |  - time.sleep / SHA-256 loop paralelo    |
+----------------------------------+     +------------------------------------------+
```

---

## Puesta en Marcha y Ejecución del Benchmark

### 1. Levantar toda la infraestructura con Docker Compose

```bash
docker compose up --build
```

Una vez que `db` (PostgreSQL 16) y `redis` (Redis 7) superan sus `healthcheck`, estarán disponibles:
- **Consola Web en Tiempo Real:** http://localhost:8000
- **Documentación OpenAPI / Swagger:** http://localhost:8000/docs
- **Healthcheck de Infraestructura:** http://localhost:8000/health

Para correr en segundo plano:

```bash
docker compose up --build -d
```

### 2. Ejecutar el Benchmark Concurrente por CLI

Instala las dependencias localmente (o ejecútalo dentro del contenedor `api`) para disparar ráfagas concurrentes y exportar `benchmarks/results.csv`:

```bash
# Caso 1: 20 tareas I/O-bound concurrentes por motor (20 ARQ + 20 Celery, 5 pasos = 1.25s I/O ideal)
python benchmarks/run_benchmark.py --count 20 --workload io --steps 5

# Caso 2: 15 tareas CPU-bound concurrentes por motor (15 ARQ + 15 Celery, 5 pasos x 200k SHA-256)
python benchmarks/run_benchmark.py --count 15 --workload cpu --steps 5
```

También puedes ejecutarlo directamente desde el contenedor `api` sin instalar nada en tu máquina host:

```bash
docker compose exec api python benchmarks/run_benchmark.py --count 20 --workload io --steps 5
docker compose exec api python benchmarks/run_benchmark.py --count 15 --workload cpu --steps 5
```

### 3. Medir el Consumo Real de Memoria RAM por Contenedor

Para capturar la huella exacta de memoria RAM en reposo (*idle*) y durante una ráfaga activa:

```bash
# Captura instantánea de RAM y CPU de los workers y servicios
docker stats --no-stream benchmark_worker_arq benchmark_worker_celery benchmark_api benchmark_redis benchmark_db
```

---

## Tabla de Resultados Empíricos

Mediciones reales obtenidas en Docker Compose (`PostgreSQL 16`, `Redis 7`, `FastAPI`, `ARQ` single-process `asyncio`, `Celery` `prefork` con `concurrency=4`):

| Escenario / Métrica | ARQ (`asyncio` 1 proc) | Celery (`prefork` 4 procs) | Diferencia / Ganador |
| :--- | :---: | :---: | :---: |
| **RAM en Reposo (`docker stats --no-stream`)** | **61.61 MiB** | 249.9 MiB | **ARQ (~4.06× menos RAM)** |
| **I/O-Bound (`count=20, steps=5`) — Avg Enqueue** | 92.24 ms | **47.29 ms** | **Celery (1.95× menor)** |
| **I/O-Bound (`count=20, steps=5`) — Avg Queue Wait** | **213.54 ms** | 2,516.38 ms | **ARQ (11.78× menor espera)** |
| **I/O-Bound (`count=20, steps=5`) — Avg Execution** | 1,312.40 ms | **1,275.60 ms** | Empate técnico (~36.8 ms) |
| **I/O-Bound (`count=20, steps=5`) — Avg Total Time** | **1,618.17 ms** | 3,839.26 ms | **ARQ (2.37× más rápido)** |
| **I/O-Bound (`count=20, steps=5`) — P95 Total Time** | **1,645.70 ms** | 6,383.94 ms | **ARQ (3.88× menor P95)** |
| **I/O-Bound (`count=20, steps=5`) — Batch Wall Time** | **1,837.77 ms** | 6,580.50 ms | **ARQ (3.58× throughput)** |
| **CPU-Bound (`count=15, steps=5`) — Avg Enqueue** | 30.05 ms | **28.89 ms** | Empate técnico (~1.16 ms) |
| **CPU-Bound (`count=15, steps=5`) — Avg Queue Wait** | 2,368.80 ms | **1,406.35 ms** | **Celery (1.68× menor espera)** |
| **CPU-Bound (`count=15, steps=5`) — Avg Execution** | 5,037.42 ms | **962.68 ms** | **Celery (5.23× más rápido)** |
| **CPU-Bound (`count=15, steps=5`) — Avg Total Time** | 7,436.27 ms | **2,397.92 ms** | **Celery (3.10× más rápido)** |
| **CPU-Bound (`count=15, steps=5`) — P95 Total Time** | 9,883.58 ms | **3,831.35 ms** | **Celery (2.58× menor P95)** |
| **CPU-Bound (`count=15, steps=5`) — Batch Wall Time** | 10,186.24 ms | **3,942.53 ms** | **Celery (2.58× throughput)** |

### Consumo de Memoria por Servicio (`docker stats --no-stream`)

| Servicio | Modelo de concurrencia | RAM en uso | % RAM (11.6 GiB) | PIDs |
| :--- | :--- | ---: | ---: | ---: |
| `benchmark_worker_arq` | Single-process (`asyncio` nativo) | **61.61 MiB** | 0.52% | 3 |
| `benchmark_worker_celery` | `prefork` (1 main + 4 workers) | **249.9 MiB** | 2.10% | 5 |
| `benchmark_db` (PostgreSQL 16) | Base de datos | 101.5 MiB | 0.85% | 43 |
| `benchmark_api` (FastAPI) | Servidor HTTP/WS asíncrono | 79.44 MiB | 0.67% | 10 |
| `benchmark_redis` (Redis 7) | Broker & Pub/Sub | 5.383 MiB | 0.05% | 6 |

---

## Referencia de Endpoints REST & WebSockets

| Método | Ruta | Código | Descripción |
| :--- | :--- | :---: | :--- |
| `GET` | `/` | `200` | Sirve la consola interactiva en tiempo real (`static/index.html`). |
| `GET` | `/health` | `200 / 503` | Verifica conectividad activa contra PostgreSQL y Redis. |
| `POST` | `/tasks` | `202` | Crea una tarea en `PENDING`, la encola en `arq` o `celery` y devuelve `TaskResponse`. |
| `POST` | `/race` | `202` | Dispara simultáneamente la misma carga en ARQ y Celery (`{arq_task_id, celery_task_id}`). |
| `GET` | `/tasks/{task_id}` | `200 / 404` | Consulta estado actual y métricas en milisegundos desde PostgreSQL. |
| `GET` | `/metrics/summary` | `200` | Promedios históricos agrupados por `engine` y `workload_type`. |
| `WS` | `/ws/tasks/{task_id}` | `101` | Emite snapshot inicial de DB + stream en vivo desde `task_updates:{task_id}` hasta finalizar. |

---

## ARQ vs Celery: ¿Cuándo elegir cada uno?

### a) Comparativa Técnica en Dimensiones Clave

| Dimensión | ARQ (Async Redis Queue) | Celery (Distributed Task Queue) |
| :--- | :--- | :--- |
| **Modelo de ejecución** | Event loop nativo `asyncio` en un solo proceso (`async def`), multitarea cooperativa sin bloqueo de hilos. | Multiproceso `prefork` por defecto (procesos OS independientes), además de modos `threads`, `gevent` o `eventlet`. |
| **Brokers soportados** | **Exclusivamente Redis** (`redis.asyncio`). | **Multi-broker:** Redis, RabbitMQ (AMQP), Amazon SQS, entre otros vía Kombu. |
| **Mejor carga de trabajo** | **I/O-bound de alta concurrencia** (llamadas HTTP/LLM, webhooks, emails, scrapers, queries async). | **CPU-bound intensivo** (hashing, compresión, generación de PDFs/imágenes, Pandas, inferencia local) y cargas mixtas síncronas. |
| **Consumo de RAM** | **Muy bajo (~61.6 MiB medidos)** incluso ejecutando 20+ tareas I/O concurrentes en un único intérprete. | **Alto (~249.9 MiB medidos)** ya que cada proceso hijo `prefork` clona el intérprete Python y las librerías importadas en memoria. |
| **Integración con FastAPI** | **100% nativa:** comparte el mismo stack `async/await`, `asyncpg`, `httpx` y modelos Pydantic sin adaptadores. | **Impedancia síncrona:** requiere drivers síncronos separados (`psycopg2`, `requests`) o wrappers aislados para evitar colisiones de event loop. |
| **Orquestación avanzada** | **Ligera pero práctica:** reintentos con backoff, deduplicación nativa con `_job_id`, ejecución diferida (`_defer_by`) y `cron_jobs` integrados. | **Nivel empresarial (Canvas):** `chain`, `group`, `chord`, `starmap`, enrutamiento avanzado de colas, prioridades y *rate-limiting* granular. |
| **Ecosistema de monitoreo** | Minimalista: logging estructurado, inspección en Redis y métricas propias (Prometheus/OpenTelemetry/PostgreSQL). | Ecosistema maduro: **Flower** (dashboard web dedicado), **Celery Beat**, eventos en tiempo real e integraciones nativas con Sentry/Datadog. |

### b) Por qué es mejor ARQ

1. **Concurrencia masiva en I/O-bound sin multiplicar procesos ni RAM:** Cuando un worker espera respuestas de APIs externas (OpenAI, Stripe, microservicios HTTP, SMTP o consultas SQL asíncronas), el hilo pasa el 99% del tiempo esperando sockets de red. En nuestras pruebas, ARQ despachó las 20 tareas simultáneas en **1,837.77 ms** con un `queue_wait` promedio de solo **213.54 ms** y **61.61 MiB** de RAM, mientras que Celery (`prefork`, concurrencia 4) saturó sus 4 procesos y obligó al resto de la cola a esperar (disparando su `queue_wait` promedio a **2,516.38 ms**).
2. **Alineación nativa con FastAPI:** En arquitecturas modernas basadas en FastAPI + SQLAlchemy 2.0 Async (`asyncpg`) + `httpx`, ARQ te permite importar y ejecutar exactamente los mismos repositorios y servicios `async def` de tu aplicación sin duplicar engines síncronos ni arriesgar errores del tipo `RuntimeError: Event loop is closed`.
3. **Simplicidad operativa y menor latencia:** Creado por Samuel Colvin (autor de Pydantic), su base de código es compacta, predecible y aprovecha Redis directamente con baja sobrecarga de serialización.
4. **Primitivas integradas listas para producción:** Incluye tareas periódicas (`cron`) dentro del mismo worker sin desplegar un contenedor *scheduler* adicional y garantiza idempotencia limpia mediante `_job_id` determinísticos.

### c) Por qué es mejor Celery

1. **Paralelismo real en CPU-bound evitando el GIL mediante `prefork`:** En Python estándar (CPython), el *Global Interpreter Lock* (GIL) impide que un solo proceso ejecute bytecode Python en múltiples núcleos simultáneamente. En nuestras pruebas CPU-bound (SHA-256), ARQ bloqueó su event loop y tardó **10,186.24 ms** (`execution_time` promedio de **5,037.42 ms**), mientras que Celery `prefork` distribuyó el cálculo entre 4 procesos independientes y terminó el lote en **3,942.53 ms** (**2.58× más throughput** y **5.23× menor tiempo de ejecución**).
2. **Workflows complejos con Canvas (`chain`, `group`, `chord`):** Cuando tu negocio exige pipelines declarativos distribuidos —por ejemplo, dividir un documento en 50 fragmentos en paralelo (`group`) y ejecutar un paso de consolidación final solo cuando todos terminen (`chord`), encadenado a una notificación (`chain`)—, Celery ofrece garantías probadas durante más de una década.
3. **Independencia del broker:** Si tu organización migra de Redis a **RabbitMQ** por garantías estrictas de enrutamiento AMQP o hacia **Amazon SQS** para operar colas 100% administradas en AWS, Celery permite cambiar el broker por configuración sin reescribir la lógica de negocio.
4. **Ecosistema maduro y estándar de la industria:** Herramientas como **Flower**, **Celery Beat** (`django-celery-beat`), soporte out-of-the-box en todos los APM comerciales y una altísima adopción laboral lo convierten en la apuesta estándar para equipos grandes con librerías Python síncronas heredadas.

### d) Guía Rápida de Decisión

- **Elige ARQ cuando:** Tu backend ya es 100% asíncrono con **FastAPI**, usas **Redis**, tus tareas son mayoritariamente **I/O-bound** (webhooks, integraciones HTTP, llamadas a LLMs, notificaciones, escrituras async) y buscas máxima concurrencia con un consumo mínimo de RAM y cero fricción operativa.
- **Elige Celery cuando:** Ejecutas cargas **CPU-bound** pesadas que requieren paralelismo multinúcleo sin bloquear un event loop, necesitas **DAGs complejos con Canvas** (`chain`/`group`/`chord`), requieres brokers como **RabbitMQ o Amazon SQS**, o dependes de librerías científicas/empresariales síncronas y monitoreo con **Flower**.

---

## Ejecución Local de Tests y Modo Standalone (Sin Docker / Render Free Tier)

El proyecto incluye una suite automatizada con `pytest` y un modo embebido opcional (`EMBEDDED_MODE=true`) que utiliza SQLite WAL + un bus Pub/Sub en memoria para validación en CI/CD o despliegues gratuitos de demostración sin infraestructura externa:

```bash
# Instalar dependencias
pip install -r requirements.txt

# Ejecutar suite completa de tests (REST, Workers, WebSockets y CLI)
pytest -v

# Arrancar servidor standalone (Render Free Tier / Demo local sin Docker):
# Build Command: pip install -r requirements.txt
# Start Command (con variable de entorno EMBEDDED_MODE=true):
uvicorn app:app --host 0.0.0.0 --port $PORT
```