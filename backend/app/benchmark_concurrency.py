
"""Concurrency stress benchmark against the live MeterFlow API.

Tests concurrent batch ingestion and concurrent admin/tenant dashboard reads.

Important:
- Successful ingestion HTTP responses indicate API acceptance, not PostgreSQL persistence.
- Zero write workers enables read-only benchmarking.
- Zero read workers enables write-only benchmarking.
"""

import argparse
import asyncio
from collections import Counter
from datetime import datetime, timezone
import os
import statistics
import time
import uuid
import math

import httpx


def percentile(values: list[float], p: float) -> float:
    """Calculate nearest-rank percentile."""
    if not values:
        return 0.0

    ordered = sorted(values)
    index = max(0, math.ceil(p * len(ordered)) - 1)
    return ordered[index]


async def main(
    base_url: str,
    write_workers: int,
    read_workers: int,
    batches_per_writer: int,
    events_per_batch: int,
    reads_per_reader: int,
    timeout: float,
    max_error_samples: int,
) -> None:

    admin_email = os.environ.get(
        "SEED_ADMIN_EMAIL", "admin@meterflow.local"
    )
    admin_password = os.environ.get(
        "SEED_ADMIN_PASSWORD", "Admin!MeterFlow2026"
    )
    tenant_password = os.environ.get(
        "SEED_TENANT_PASSWORD", "Tenant!MeterFlow2026"
    )

    tenant_creds = [
        ("alice@acme.local", "mf_live_demo_acme_cloud_001"),
        ("bob@nova.local", "mf_live_demo_nova_ai_001"),
        ("carol@helios.local", "mf_live_demo_helios_robotics_001"),
        ("ops@stratos.local", "mf_live_demo_stratos_compute_001"),
        ("eng@vertex.local", "mf_live_demo_vertex_labs_001"),
    ]

    # Authenticate before starting the benchmark.
    async with httpx.AsyncClient(
        base_url=base_url,
        timeout=timeout,
    ) as client:

        admin_login = await client.post(
            "/api/v1/auth/login",
            json={
                "email": admin_email,
                "password": admin_password,
            },
        )
        admin_login.raise_for_status()
        admin_token = admin_login.json()["access_token"]

        tenant_tokens: list[str] = []
        api_keys: list[str] = []

        for email, api_key in tenant_creds:
            response = await client.post(
                "/api/v1/auth/login",
                json={
                    "email": email,
                    "password": tenant_password,
                },
            )
            response.raise_for_status()

            tenant_tokens.append(
                response.json()["access_token"]
            )
            api_keys.append(api_key)

    if write_workers > 0 and not api_keys:
        raise RuntimeError("No tenant API keys available.")

    if read_workers > 0 and not tenant_tokens:
        raise RuntimeError("No tenant authentication tokens available.")

    # Benchmark metrics.
    write_latencies: list[float] = []
    read_latencies: list[float] = []

    write_errors = 0
    read_errors = 0

    write_batches_attempted = 0
    write_batches_successful = 0
    read_requests_attempted = 0
    read_requests_successful = 0

    api_accepted_events = 0

    write_status_codes: Counter = Counter()
    read_status_codes: Counter = Counter()
    endpoint_errors: Counter = Counter()

    error_samples: list[str] = []

    def record_error(message: str) -> None:
        if len(error_samples) < max_error_samples:
            error_samples.append(message)

    limits = httpx.Limits(
        max_connections=max(200, write_workers + read_workers),
        max_keepalive_connections=100,
    )

    async with httpx.AsyncClient(
        base_url=base_url,
        timeout=timeout,
        limits=limits,
    ) as client:

        async def writer(worker_id: int) -> None:
            nonlocal write_errors
            nonlocal write_batches_attempted
            nonlocal write_batches_successful
            nonlocal api_accepted_events

            api_key = api_keys[worker_id % len(api_keys)]
            run_tag = uuid.uuid4().hex[:8]

            for batch_number in range(batches_per_writer):

                now_iso = datetime.now(timezone.utc).isoformat()

                batch_events = [
                    {
                        "event_id": (
                            f"bench-{run_tag}-w{worker_id}"
                            f"-b{batch_number}-i{i}"
                        ),
                        "event_type": "api.request",
                        "quantity": 12.5,
                        "unit": "requests",
                        "attributes": {
                            "bench": True,
                            "worker": worker_id,
                        },
                        "occurred_at": now_iso,
                    }
                    for i in range(events_per_batch)
                ]

                write_batches_attempted += 1

                start = time.perf_counter()

                try:
                    response = await client.post(
                        "/api/v1/ingest/events",
                        headers={"X-API-Key": api_key},
                        json={"events": batch_events},
                    )

                    write_status_codes[response.status_code] += 1

                    if response.status_code in (200, 202):
                        write_batches_successful += 1
                        api_accepted_events += events_per_batch
                    else:
                        write_errors += 1
                        record_error(
                            f"WRITE | worker={worker_id} "
                            f"batch={batch_number} "
                            f"status={response.status_code} "
                            f"body={response.text[:500]}"
                        )

                except Exception as exc:
                    write_errors += 1
                    record_error(
                        f"WRITE EXCEPTION | worker={worker_id} "
                        f"batch={batch_number} "
                        f"error={exc!r}"
                    )

                finally:
                    latency = (
                        time.perf_counter() - start
                    ) * 1000.0

                    write_latencies.append(latency)

        async def reader(worker_id: int) -> None:
            nonlocal read_errors
            nonlocal read_requests_attempted
            nonlocal read_requests_successful

            token = tenant_tokens[
                worker_id % len(tenant_tokens)
            ]

            tenant_paths = [
                "/api/v1/tenant/overview",
                "/api/v1/tenant/analytics",
                "/api/v1/tenant/events?page=1&page_size=20",
                "/api/v1/tenant/ingestion?page=1&page_size=20",
            ]

            admin_paths = [
                "/api/v1/admin/overview",
                "/api/v1/admin/tenants",
                "/api/v1/admin/events?page=1&page_size=20",
            ]

            for request_number in range(reads_per_reader):

                is_admin_read = (
                    worker_id % 4 == 0
                    and request_number % 2 == 0
                )

                if is_admin_read:
                    path = admin_paths[
                        request_number % len(admin_paths)
                    ]
                    headers = {
                        "Authorization": f"Bearer {admin_token}"
                    }
                else:
                    path = tenant_paths[
                        request_number % len(tenant_paths)
                    ]
                    headers = {
                        "Authorization": f"Bearer {token}"
                    }

                read_requests_attempted += 1

                start = time.perf_counter()

                try:
                    response = await client.get(
                        path,
                        headers=headers,
                    )

                    read_status_codes[response.status_code] += 1

                    if response.status_code == 200:
                        read_requests_successful += 1
                    else:
                        read_errors += 1
                        endpoint_errors[path] += 1

                        record_error(
                            f"READ | worker={worker_id} "
                            f"path={path} "
                            f"status={response.status_code} "
                            f"body={response.text[:500]}"
                        )

                except Exception as exc:
                    read_errors += 1
                    endpoint_errors[path] += 1

                    record_error(
                        f"READ EXCEPTION | worker={worker_id} "
                        f"path={path} "
                        f"error={exc!r}"
                    )

                finally:
                    latency = (
                        time.perf_counter() - start
                    ) * 1000.0

                    read_latencies.append(latency)

        print("\n=== MeterFlow Concurrency Benchmark ===")
        print(f"API URL: {base_url}")
        print(f"Write workers: {write_workers}")
        print(f"Read workers: {read_workers}")

        print(
            f"Planned events: "
            f"{write_workers * batches_per_writer * events_per_batch:,}"
        )
        print(
            f"Planned read requests: "
            f"{read_workers * reads_per_reader:,}"
        )

        if write_workers == 0:
            print("Mode: READ-ONLY")

        elif read_workers == 0:
            print("Mode: WRITE-ONLY")

        else:
            print("Mode: MIXED READ/WRITE")

        print("\nStarting benchmark...")

        benchmark_start = time.perf_counter()

        await asyncio.gather(
            *[
                writer(worker_id)
                for worker_id in range(write_workers)
            ],
            *[
                reader(worker_id)
                for worker_id in range(read_workers)
            ],
        )

        elapsed = time.perf_counter() - benchmark_start

    # Results.
    print("\n" + "=" * 55)
    print("METERFLOW CONCURRENCY BENCHMARK RESULTS")
    print("=" * 55)

    print(f"\nTotal elapsed: {elapsed:.2f} seconds")

    print("\n--- WRITE RESULTS ---")

    print(f"Batches attempted: {write_batches_attempted:,}")
    print(f"Successful batches: {write_batches_successful:,}")
    print(f"Failed batches: {write_errors:,}")

    print(
        f"API-accepted events (inferred from successful responses): "
        f"{api_accepted_events:,}"
    )

    print(
        f"API-acceptance throughput: "
        f"{api_accepted_events / max(elapsed, 0.01):,.1f} events/sec"
    )

    if write_latencies:
        print(
            f"Batch latency: "
            f"avg={statistics.mean(write_latencies):.1f}ms | "
            f"p50={percentile(write_latencies, 0.50):.1f}ms | "
            f"p95={percentile(write_latencies, 0.95):.1f}ms | "
            f"p99={percentile(write_latencies, 0.99):.1f}ms"
        )

    if write_status_codes:
        print(f"HTTP status codes: {dict(write_status_codes)}")

    print("\n--- READ RESULTS ---")

    print(f"Requests attempted: {read_requests_attempted:,}")
    print(f"Successful requests: {read_requests_successful:,}")
    print(f"Failed requests: {read_errors:,}")

    print(
        f"Read throughput: "
        f"{read_requests_successful / max(elapsed, 0.01):,.2f} successful req/sec"
    )

    if read_latencies:
        print(
            f"Read latency: "
            f"avg={statistics.mean(read_latencies):.1f}ms | "
            f"p50={percentile(read_latencies, 0.50):.1f}ms | "
            f"p95={percentile(read_latencies, 0.95):.1f}ms | "
            f"p99={percentile(read_latencies, 0.99):.1f}ms"
        )

    if read_status_codes:
        print(f"HTTP status codes: {dict(read_status_codes)}")

    if endpoint_errors:
        print("\n--- FAILURES BY ENDPOINT ---")

        for path, count in endpoint_errors.most_common():
            print(f"{path}: {count} failures")

    if error_samples:
        print("\n--- ERROR DETAILS ---")

        for error in error_samples:
            print(error)

    print("\n" + "=" * 55)

    print(
        "NOTE: Successful ingestion HTTP responses indicate API "
        "acceptance, NOT confirmed PostgreSQL persistence."
    )

    print("=" * 55)

    if write_errors > 0 or read_errors > 0:
        raise SystemExit(1)


if __name__ == "__main__":

    parser = argparse.ArgumentParser(
        description="MeterFlow concurrent read/write benchmark"
    )

    parser.add_argument(
        "--base-url",
        default="http://127.0.0.1:8100",
    )

    parser.add_argument(
        "--write-workers",
        type=int,
        default=32,
        help="Concurrent event ingestion workers. Set 0 for read-only.",
    )

    parser.add_argument(
        "--read-workers",
        type=int,
        default=32,
        help="Concurrent dashboard readers. Set 0 for write-only.",
    )

    parser.add_argument(
        "--batches-per-writer",
        type=int,
        default=20,
    )

    parser.add_argument(
        "--events-per-batch",
        type=int,
        default=50,
    )

    parser.add_argument(
        "--reads-per-reader",
        type=int,
        default=25,
    )

    parser.add_argument(
        "--timeout",
        type=float,
        default=30.0,
        help="HTTP request timeout in seconds.",
    )

    parser.add_argument(
        "--max-error-samples",
        type=int,
        default=20,
        help="Maximum number of error details to print.",
    )

    args = parser.parse_args()

    if args.write_workers < 0 or args.read_workers < 0:
        parser.error("Worker counts cannot be negative.")

    if args.write_workers == 0 and args.read_workers == 0:
        parser.error("At least one worker type must be greater than zero.")

    if args.batches_per_writer < 0:
        parser.error("--batches-per-writer cannot be negative.")

    if args.events_per_batch <= 0:
        parser.error("--events-per-batch must be greater than zero.")

    if args.reads_per_reader < 0:
        parser.error("--reads-per-reader cannot be negative.")

    if args.timeout <= 0:
        parser.error("--timeout must be greater than zero.")

    if args.max_error_samples < 0:
        parser.error("--max-error-samples cannot be negative.")

    asyncio.run(
        main(
            base_url=args.base_url,
            write_workers=args.write_workers,
            read_workers=args.read_workers,
            batches_per_writer=args.batches_per_writer,
            events_per_batch=args.events_per_batch,
            reads_per_reader=args.reads_per_reader,
            timeout=args.timeout,
            max_error_samples=args.max_error_samples,
        )
    )
