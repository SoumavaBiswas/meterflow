"""Concurrency stress benchmark against live MeterFlow API + 50M-row PostgreSQL.

Runs heavy concurrent batch ingestion writes across multiple tenants simultaneously
while running heavy concurrent admin & tenant dashboard reads.
"""

import argparse
import asyncio
from datetime import datetime, timezone
import os
import statistics
import time
import uuid

import httpx


async def main(
    base_url: str,
    write_workers: int,
    read_workers: int,
    batches_per_writer: int,
    events_per_batch: int,
    reads_per_reader: int,
) -> None:
    admin_email = os.environ.get("SEED_ADMIN_EMAIL", "admin@meterflow.local")
    admin_password = os.environ.get("SEED_ADMIN_PASSWORD", "Admin!MeterFlow2026")
    tenant_password = os.environ.get("SEED_TENANT_PASSWORD", "Tenant!MeterFlow2026")

    tenant_creds = [
        ("alice@acme.local", "mf_live_demo_acme_cloud_001"),
        ("bob@nova.local", "mf_live_demo_nova_ai_001"),
        ("carol@helios.local", "mf_live_demo_helios_robotics_001"),
        ("ops@stratos.local", "mf_live_demo_stratos_compute_001"),
        ("eng@vertex.local", "mf_live_demo_vertex_labs_001"),
    ]

    async with httpx.AsyncClient(base_url=base_url, timeout=30.0) as client:
        admin_login = await client.post(
            "/api/v1/auth/login",
            json={"email": admin_email, "password": admin_password},
        )
        admin_login.raise_for_status()
        admin_token = admin_login.json()["access_token"]

        tenant_tokens: list[str] = []
        api_keys: list[str] = []
        for email, api_key in tenant_creds:
            resp = await client.post(
                "/api/v1/auth/login",
                json={"email": email, "password": tenant_password},
            )
            resp.raise_for_status()
            tenant_tokens.append(resp.json()["access_token"])
            api_keys.append(api_key)

    write_latencies: list[float] = []
    read_latencies: list[float] = []
    write_errors = 0
    read_errors = 0
    events_written = 0

    limits = httpx.Limits(max_connections=200, max_keepalive_connections=100)
    async with httpx.AsyncClient(base_url=base_url, timeout=30.0, limits=limits) as client:
        async def writer(worker_id: int) -> None:
            nonlocal write_errors, events_written
            api_key = api_keys[worker_id % len(api_keys)]
            run_tag = uuid.uuid4().hex[:8]
            for b in range(batches_per_writer):
                now_iso = datetime.now(timezone.utc).isoformat()
                batch_events = [
                    {
                        "event_id": f"bench-{run_tag}-w{worker_id}-b{b}-i{i}",
                        "event_type": "api.request",
                        "quantity": 12.5,
                        "unit": "requests",
                        "attributes": {"bench": True, "worker": worker_id},
                        "occurred_at": now_iso,
                    }
                    for i in range(events_per_batch)
                ]
                t0 = time.perf_counter()
                try:
                    resp = await client.post(
                        "/api/v1/ingest/events",
                        headers={"X-API-Key": api_key},
                        json={"events": batch_events},
                    )
                    lat = (time.perf_counter() - t0) * 1000.0
                    write_latencies.append(lat)
                    if resp.status_code in (200, 202):
                        events_written += events_per_batch
                    else:
                        write_errors += 1
                except Exception:
                    write_errors += 1

        async def reader(worker_id: int) -> None:
            nonlocal read_errors
            token = tenant_tokens[worker_id % len(tenant_tokens)]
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
            for r in range(reads_per_reader):
                is_admin_read = (worker_id % 4 == 0) and (r % 2 == 0)
                if is_admin_read:
                    path = admin_paths[r % len(admin_paths)]
                    hdr = {"Authorization": f"Bearer {admin_token}"}
                else:
                    path = tenant_paths[r % len(tenant_paths)]
                    hdr = {"Authorization": f"Bearer {token}"}
                t0 = time.perf_counter()
                try:
                    resp = await client.get(path, headers=hdr)
                    lat = (time.perf_counter() - t0) * 1000.0
                    read_latencies.append(lat)
                    if resp.status_code != 200:
                        read_errors += 1
                except Exception:
                    read_errors += 1

        print(
            f"Launching concurrency benchmark: {write_workers} concurrent writers "
            f"({write_workers * batches_per_writer * events_per_batch:,} events) + "
            f"{read_workers} concurrent readers ({read_workers * reads_per_reader:,} requests)..."
        )
        t_bench = time.perf_counter()
        await asyncio.gather(
            *[writer(w) for w in range(write_workers)],
            *[reader(r) for r in range(read_workers)],
        )
        elapsed = time.perf_counter() - t_bench

    def pct(vals: list[float], p: float) -> float:
        if not vals:
            return 0.0
        s = sorted(vals)
        idx = min(int(p * len(s)), len(s) - 1)
        return s[idx]

    print("\n=== MeterFlow Concurrency Benchmark Results ===")
    print(f"Total Elapsed: {elapsed:.2f}s")
    print(
        f"Writes: {events_written:,} events across {len(write_latencies)} batches | "
        f"Errors: {write_errors} | "
        f"Throughput: {events_written / max(elapsed, 0.01):,.1f} events/sec"
    )
    if write_latencies:
        print(
            f"Write Batch Latency: avg={statistics.mean(write_latencies):.1f}ms | "
            f"p95={pct(write_latencies, 0.95):.1f}ms | p99={pct(write_latencies, 0.99):.1f}ms"
        )
    print(
        f"Reads: {len(read_latencies):,} requests | Errors: {read_errors} | "
        f"Throughput: {len(read_latencies) / max(elapsed, 0.01):,.1f} req/sec"
    )
    if read_latencies:
        print(
            f"Read Latency: avg={statistics.mean(read_latencies):.1f}ms | "
            f"p95={pct(read_latencies, 0.95):.1f}ms | p99={pct(read_latencies, 0.99):.1f}ms"
        )

    if write_errors > 0 or read_errors > 0:
        raise SystemExit(1)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="http://127.0.0.1:8100")
    parser.add_argument("--write-workers", type=int, default=32)
    parser.add_argument("--read-workers", type=int, default=32)
    parser.add_argument("--batches-per-writer", type=int, default=20)
    parser.add_argument("--events-per-batch", type=int, default=50)
    parser.add_argument("--reads-per-reader", type=int, default=25)
    args = parser.parse_args()
    asyncio.run(
        main(
            base_url=args.base_url,
            write_workers=args.write_workers,
            read_workers=args.read_workers,
            batches_per_writer=args.batches_per_writer,
            events_per_batch=args.events_per_batch,
            reads_per_reader=args.reads_per_reader,
        )
    )
