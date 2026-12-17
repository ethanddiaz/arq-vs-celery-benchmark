from __future__ import annotations

import argparse
import asyncio
import csv
import math
import time
from pathlib import Path
from typing import Any

import httpx

DEFAULT_BASE_URL = "http://localhost:8000"
DEFAULT_CSV_PATH = Path(__file__).resolve().parent / "results.csv"
TERMINAL_STATUSES = {"COMPLETED", "FAILED"}


def percentile(sorted_values: list[float], pct: float) -> float:
    """Compute linear-interpolated percentile (e.g. p95) on a non-empty sorted list."""
    if not sorted_values:
        return 0.0
    if len(sorted_values) == 1:
        return round(sorted_values[0], 2)
    rank = (pct / 100.0) * (len(sorted_values) - 1)
    low = int(math.floor(rank))
    high = int(math.ceil(rank))
    weight = rank - low
    interpolated = sorted_values[low] * (1.0 - weight) + sorted_values[high] * weight
    return round(interpolated, 2)


def compute_metric_stats(values: list[float]) -> dict[str, float]:
    """Return min, avg, p95, and max in milliseconds for a list of measurements."""
    if not values:
        return {"min": 0.0, "avg": 0.0, "p95": 0.0, "max": 0.0}
    ordered = sorted(values)
    return {
        "min": round(ordered[0], 2),
        "avg": round(sum(ordered) / len(ordered), 2),
        "p95": percentile(ordered, 95.0),
        "max": round(ordered[-1], 2),
    }


async def _submit_task(
    client: httpx.AsyncClient,
    engine: str,
    workload_type: str,
    steps: int,
) -> str:
    resp = await client.post(
        "/tasks",
        json={"engine": engine, "workload_type": workload_type, "steps": steps},
    )
    resp.raise_for_status()
    return str(resp.json()["id"])


async def _wait_for_task(
    client: httpx.AsyncClient,
    task_id: str,
    poll_interval: float,
    timeout_seconds: float,
) -> dict[str, Any]:
    deadline = time.perf_counter() + timeout_seconds
    while time.perf_counter() < deadline:
        resp = await client.get(f"/tasks/{task_id}")
        resp.raise_for_status()
        data: dict[str, Any] = resp.json()
        if data.get("status") in TERMINAL_STATUSES:
            return data
        await asyncio.sleep(poll_interval)
    raise TimeoutError(f"Task {task_id} did not finish within {timeout_seconds}s")


async def _benchmark_engine_batch(
    client: httpx.AsyncClient,
    engine: str,
    count: int,
    workload_type: str,
    steps: int,
    poll_interval: float,
    timeout_seconds: float,
) -> tuple[list[dict[str, Any]], float]:
    """Dispatch `count` concurrent tasks to `engine` and measure total batch wall-clock ms."""
    t0 = time.perf_counter()
    task_ids = await asyncio.gather(
        *[_submit_task(client, engine, workload_type, steps) for _ in range(count)]
    )
    completed_tasks = await asyncio.gather(
        *[
            _wait_for_task(client, tid, poll_interval=poll_interval, timeout_seconds=timeout_seconds)
            for tid in task_ids
        ]
    )
    wall_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    return list(completed_tasks), wall_ms


def format_console_table(summary_rows: list[dict[str, Any]]) -> str:
    """Render clean aligned ASCII benchmark report table."""
    headers = [
        "Engine",
        "Workload",
        "Metric",
        "Count",
        "Min (ms)",
        "Avg (ms)",
        "P95 (ms)",
        "Max (ms)",
        "Batch Wall (ms)",
    ]
    matrix: list[list[str]] = []
    for row in summary_rows:
        matrix.append(
            [
                str(row["engine"]).upper(),
                str(row["workload"]).upper(),
                str(row["metric"]),
                str(row["count"]),
                f"{row['min_ms']:.2f}",
                f"{row['avg_ms']:.2f}",
                f"{row['p95_ms']:.2f}",
                f"{row['max_ms']:.2f}",
                f"{row['batch_wall_ms']:.2f}",
            ]
        )

    widths = [
        max(len(headers[col]), *(len(r[col]) for r in matrix)) if matrix else len(headers[col])
        for col in range(len(headers))
    ]

    sep = "+-" + "-+-".join("-" * w for w in widths) + "-+"
    head_line = "| " + " | ".join(headers[i].ljust(widths[i]) for i in range(len(headers))) + " |"

    lines = [sep, head_line, sep]
    for idx, r in enumerate(matrix):
        line = "| " + " | ".join(
            r[i].rjust(widths[i]) if i >= 3 else r[i].ljust(widths[i])
            for i in range(len(headers))
        ) + " |"
        lines.append(line)
        if idx == 3 and len(matrix) > 4:
            lines.append(sep)
    lines.append(sep)
    return "\n".join(lines)


def export_results_csv(
    csv_path: Path,
    raw_tasks: list[dict[str, Any]],
    batch_walls: dict[str, float],
) -> None:
    """Export per-task measurements to benchmarks/results.csv."""
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = [
        "task_id",
        "engine",
        "workload_type",
        "steps",
        "status",
        "enqueue_latency_ms",
        "queue_wait_ms",
        "execution_time_ms",
        "total_time_ms",
        "engine_batch_wall_ms",
    ]
    with csv_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        for task in raw_tasks:
            eng = str(task.get("engine", ""))
            writer.writerow(
                {
                    "task_id": task.get("id"),
                    "engine": eng,
                    "workload_type": task.get("workload_type"),
                    "steps": task.get("steps"),
                    "status": task.get("status"),
                    "enqueue_latency_ms": task.get("enqueue_latency_ms"),
                    "queue_wait_ms": task.get("queue_wait_ms"),
                    "execution_time_ms": task.get("execution_time_ms"),
                    "total_time_ms": task.get("total_time_ms"),
                    "engine_batch_wall_ms": batch_walls.get(eng, 0.0),
                }
            )


async def run_benchmark(
    *,
    count: int = 20,
    workload: str = "io",
    steps: int = 5,
    base_url: str = DEFAULT_BASE_URL,
    csv_output: Path = DEFAULT_CSV_PATH,
    poll_interval: float = 0.12,
    timeout_seconds: float = 300.0,
    transport: httpx.AsyncBaseTransport | None = None,
) -> dict[str, Any]:
    """Execute head-to-head concurrent benchmark for ARQ vs Celery and export CSV."""
    client_kwargs: dict[str, Any] = {
        "base_url": base_url,
        "timeout": httpx.Timeout(30.0),
    }
    if transport is not None:
        client_kwargs["transport"] = transport

    async with httpx.AsyncClient(**client_kwargs) as client:
        health = await client.get("/health")
        health.raise_for_status()

        print(
            f"\n[Benchmark] Launching {count} ARQ tasks + {count} Celery tasks "
            f"(workload={workload.upper()}, steps={steps}) against {base_url}..."
        )

        # Run ARQ batch and Celery batch sequentially so they don't compete for host CPU/DB I/O
        arq_tasks, arq_wall_ms = await _benchmark_engine_batch(
            client,
            engine="arq",
            count=count,
            workload_type=workload,
            steps=steps,
            poll_interval=poll_interval,
            timeout_seconds=timeout_seconds,
        )
        celery_tasks, celery_wall_ms = await _benchmark_engine_batch(
            client,
            engine="celery",
            count=count,
            workload_type=workload,
            steps=steps,
            poll_interval=poll_interval,
            timeout_seconds=timeout_seconds,
        )

    all_tasks = arq_tasks + celery_tasks
    batch_walls = {"arq": arq_wall_ms, "celery": celery_wall_ms}

    metrics_keys = [
        ("enqueue_latency_ms", "enqueue_latency"),
        ("queue_wait_ms", "queue_wait"),
        ("execution_time_ms", "execution_time"),
        ("total_time_ms", "total_time"),
    ]

    summary_rows: list[dict[str, Any]] = []
    for eng, eng_tasks in (("arq", arq_tasks), ("celery", celery_tasks)):
        ok_tasks = [t for t in eng_tasks if t.get("status") == "COMPLETED"]
        for field_key, label in metrics_keys:
            vals = [
                float(t[field_key])
                for t in ok_tasks
                if t.get(field_key) is not None
            ]
            stats = compute_metric_stats(vals)
            summary_rows.append(
                {
                    "engine": eng,
                    "workload": workload,
                    "metric": label,
                    "count": len(ok_tasks),
                    "min_ms": stats["min"],
                    "avg_ms": stats["avg"],
                    "p95_ms": stats["p95"],
                    "max_ms": stats["max"],
                    "batch_wall_ms": batch_walls[eng],
                }
            )

    export_results_csv(csv_output, all_tasks, batch_walls)

    table_str = format_console_table(summary_rows)
    print("\n" + table_str)

    winner = "ARQ" if arq_wall_ms <= celery_wall_ms else "CELERY"
    faster_ratio = (
        round(celery_wall_ms / arq_wall_ms, 2)
        if arq_wall_ms <= celery_wall_ms and arq_wall_ms > 0
        else round(arq_wall_ms / celery_wall_ms, 2)
        if celery_wall_ms > 0
        else 1.0
    )
    print(
        f"\n[Winner: {winner}] Batch Wall-Clock -> ARQ: {arq_wall_ms:.2f} ms | "
        f"Celery: {celery_wall_ms:.2f} ms ({faster_ratio}x throughput advantage)"
    )
    print(f"[CSV Exported] {csv_output}\n")

    return {
        "summary": summary_rows,
        "batch_walls": batch_walls,
        "csv_path": str(csv_output),
        "winner": winner.lower(),
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Concurrent ARQ vs Celery Benchmark Runner"
    )
    parser.add_argument(
        "--count",
        type=int,
        default=20,
        help="Number of concurrent tasks to dispatch per engine (default: 20)",
    )
    parser.add_argument(
        "--workload",
        choices=["io", "cpu"],
        default="io",
        help="Workload profile to benchmark ('io' or 'cpu', default: 'io')",
    )
    parser.add_argument(
        "--steps",
        type=int,
        default=5,
        help="Execution steps per task (default: 5)",
    )
    parser.add_argument(
        "--base-url",
        type=str,
        default=DEFAULT_BASE_URL,
        help=f"FastAPI base URL (default: {DEFAULT_BASE_URL})",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=DEFAULT_CSV_PATH,
        help=f"Output CSV path (default: {DEFAULT_CSV_PATH})",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    asyncio.run(
        run_benchmark(
            count=args.count,
            workload=args.workload,
            steps=args.steps,
            base_url=args.base_url,
            csv_output=args.output,
        )
    )


if __name__ == "__main__":
    main()
