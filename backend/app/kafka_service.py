import asyncio
from collections import defaultdict
from datetime import datetime, timezone
import json
import logging
import random
import time
from typing import Any, Optional
import uuid

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.admin import AIOKafkaAdminClient
from aiokafka.structs import TopicPartition
from sqlalchemy import update
from sqlalchemy.dialects.postgresql import insert as pg_insert

from app.config import get_settings
from app.database import open_rls_session
from app.models import (
    DlqEvent,
    IngestionRecord,
    IngestionStageRollup,
    UsageDailyRollup,
    UsageEvent,
    UsageHourlyRollup,
)

logger = logging.getLogger(__name__)


class KafkaService:
    def __init__(self) -> None:
        self._producer: Optional[AIOKafkaProducer] = None
        self._lag_cache: Optional[dict[str, Any]] = None
        self._lag_cache_ts: float = 0.0
        self._lag_lock = asyncio.Lock()

    async def start(self) -> None:
        settings = get_settings()
        if not settings.KAFKA_ENABLED:
            return
        try:
            producer = AIOKafkaProducer(
                bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if k else None,
                request_timeout_ms=5000,
                linger_ms=5,
                max_batch_size=262144,
            )
            await producer.start()
            self._producer = producer
            logger.info("Kafka producer connected to %s", settings.KAFKA_BOOTSTRAP_SERVERS)
        except Exception as exc:
            logger.warning("Kafka producer unavailable at startup: %s", exc)
            self._producer = None

    async def stop(self) -> None:
        if self._producer is not None:
            await self._producer.stop()
            self._producer = None

    @property
    def is_connected(self) -> bool:
        return self._producer is not None

    async def publish_event(
        self,
        topic: str,
        key: str,
        payload: dict[str, Any],
    ) -> tuple[str, int, int]:
        if self._producer is None:
            await self.start()
        if self._producer is None:
            raise RuntimeError("Kafka broker is unreachable")
        record_metadata = await self._producer.send_and_wait(topic, value=payload, key=key)
        return record_metadata.topic, record_metadata.partition, record_metadata.offset

    async def publish_batch(
        self,
        topic: str,
        key: str,
        payloads: list[dict[str, Any]],
    ) -> list[tuple[str, int, int] | Exception]:
        """Pipeline an entire batch into aiokafka's accumulator and await broker acks together."""
        if not payloads:
            return []
        if self._producer is None:
            await self.start()
        if self._producer is None:
            err = RuntimeError("Kafka broker is unreachable")
            return [err for _ in payloads]

        futures = []
        for payload in payloads:
            try:
                fut = await self._producer.send(topic, value=payload, key=key)
                futures.append(fut)
            except Exception as exc:
                futures.append(exc)

        wait_indices = [i for i, f in enumerate(futures) if not isinstance(f, Exception)]
        if wait_indices:
            resolved = await asyncio.gather(
                *[futures[i] for i in wait_indices], return_exceptions=True
            )
            for idx, res in zip(wait_indices, resolved):
                futures[idx] = res

        results: list[tuple[str, int, int] | Exception] = []
        for item in futures:
            if isinstance(item, Exception):
                results.append(item)
            else:
                results.append((item.topic, item.partition, item.offset))
        return results

    async def get_broker_lag_info(self, max_age_seconds: float = 5.0) -> dict[str, Any]:
        settings = get_settings()
        if not settings.KAFKA_ENABLED:
            return {
                "broker_reachable": False,
                "total_lag": 0,
                "partition_lags": [],
            }

        now = time.monotonic()
        if self._lag_cache is not None and (now - self._lag_cache_ts) < max_age_seconds:
            return self._lag_cache

        async with self._lag_lock:
            now = time.monotonic()
            if self._lag_cache is not None and (now - self._lag_cache_ts) < max_age_seconds:
                return self._lag_cache

            info = await self._fetch_broker_lag_info(settings)
            self._lag_cache = info
            self._lag_cache_ts = time.monotonic()
            return info

    async def _fetch_broker_lag_info(self, settings) -> dict[str, Any]:

        consumer: Optional[AIOKafkaConsumer] = None
        admin: Optional[AIOKafkaAdminClient] = None
        try:
            consumer = AIOKafkaConsumer(
                bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
                group_id=settings.KAFKA_CONSUMER_GROUP,
                request_timeout_ms=3000,
            )
            await consumer.start()
            partitions = consumer.partitions_for_topic(settings.KAFKA_EVENTS_TOPIC)
            if not partitions:
                return {
                    "broker_reachable": True,
                    "total_lag": 0,
                    "partition_lags": [],
                }

            tps = [TopicPartition(settings.KAFKA_EVENTS_TOPIC, p) for p in sorted(partitions)]
            end_offsets = await consumer.end_offsets(tps)

            admin = AIOKafkaAdminClient(
                bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
                request_timeout_ms=3000,
            )
            await admin.start()
            committed = await admin.list_consumer_group_offsets(settings.KAFKA_CONSUMER_GROUP)

            partition_lags = []
            total_lag = 0
            for tp in tps:
                end_off = int(end_offsets.get(tp, 0))
                comm_meta = committed.get(tp)
                comm_off = int(comm_meta.offset) if comm_meta and comm_meta.offset >= 0 else 0
                lag = max(0, end_off - comm_off)
                total_lag += lag
                partition_lags.append(
                    {
                        "topic": tp.topic,
                        "partition": tp.partition,
                        "end_offset": end_off,
                        "committed_offset": comm_off,
                        "lag": lag,
                    }
                )
            return {
                "broker_reachable": True,
                "total_lag": total_lag,
                "partition_lags": partition_lags,
            }
        except Exception as exc:
            logger.debug("Kafka lag check failed: %s", exc)
            return {
                "broker_reachable": False,
                "total_lag": 0,
                "partition_lags": [],
            }
        finally:
            if admin is not None:
                try:
                    await admin.close()
                except Exception:
                    pass
            if consumer is not None:
                try:
                    await consumer.stop()
                except Exception:
                    pass


kafka_service = KafkaService()


def _parse_ts(val: Any, fallback: datetime) -> datetime:
    if val is None:
        return fallback
    if isinstance(val, datetime):
        return val
    return datetime.fromisoformat(str(val).replace("Z", "+00:00"))


async def increment_stage_rollup(
    session,
    tenant_id: uuid.UUID,
    status: str,
    delta: int,
) -> None:
    if delta == 0:
        return
    shard_id = random.randint(0, 15)
    stmt = (
        pg_insert(IngestionStageRollup)
        .values(
            tenant_id=tenant_id,
            status=status,
            shard_id=shard_id,
            record_count=delta,
        )
        .on_conflict_do_update(
            index_elements=["tenant_id", "status", "shard_id"],
            set_={"record_count": IngestionStageRollup.record_count + delta},
        )
    )
    await session.execute(stmt)


async def persist_events_batch(
    payloads: list[dict[str, Any]],
    inject_failure_reason: Optional[str] = None,
) -> tuple[int, int]:
    """Batch-persist ingested events under tenant RLS and update hourly & stage rollups.

    Events are grouped by tenant_id so every write transaction runs with strict
    tenant-scoped PostgreSQL RLS and deterministic rollup key ordering (deadlock-free).
    Returns (persisted_count, failed_count).
    """
    if not payloads:
        return 0, 0

    now = datetime.now(timezone.utc)
    by_tenant: dict[uuid.UUID, list[dict[str, Any]]] = defaultdict(list)
    for p in payloads:
        by_tenant[uuid.UUID(str(p["tenant_id"]))].append(p)

    total_persisted = 0
    total_failed = 0

    for tenant_id in sorted(by_tenant.keys()):
        tenant_payloads = by_tenant[tenant_id]
        valid_rows: list[dict[str, Any]] = []
        valid_event_ids: list[str] = []
        failed_payloads: list[tuple[dict[str, Any], str]] = []

        for p in tenant_payloads:
            if inject_failure_reason or p.get("_inject_failure"):
                reason = inject_failure_reason or str(
                    p.get("_failure_reason", "Simulated validation/processing failure")
                )
                failed_payloads.append((p, reason))
                continue

            occurred_at = _parse_ts(p.get("occurred_at"), now)
            ingested_at = _parse_ts(p.get("ingested_at"), now)
            api_key_id = uuid.UUID(str(p["api_key_id"])) if p.get("api_key_id") else None
            ev_id = str(p["event_id"])
            valid_event_ids.append(ev_id)
            valid_rows.append(
                {
                    "id": uuid.uuid4(),
                    "tenant_id": tenant_id,
                    "event_id": ev_id,
                    "event_type": str(p["event_type"]),
                    "quantity": float(p["quantity"]),
                    "unit": str(p["unit"]),
                    "attributes": p.get("attributes") or {},
                    "occurred_at": occurred_at,
                    "ingested_at": ingested_at,
                    "persisted_at": now,
                    "api_key_id": api_key_id,
                }
            )

        async with open_rls_session(role="ingest_worker", tenant_id=tenant_id) as session:
            if valid_rows:
                stmt = (
                    pg_insert(UsageEvent)
                    .values(valid_rows)
                    .on_conflict_do_nothing(constraint="uq_usage_events_tenant_event_id")
                    .returning(
                        UsageEvent.occurred_at,
                        UsageEvent.event_type,
                        UsageEvent.unit,
                        UsageEvent.quantity,
                    )
                )
                inserted = (await session.execute(stmt)).all()
                total_persisted += len(inserted)

                if inserted:
                    rollup_agg: dict[tuple[datetime, str, str], tuple[int, float]] = {}
                    for occ_at, ev_type, unit, qty in inserted:
                        bucket_hr = occ_at.astimezone(timezone.utc).replace(
                            minute=0, second=0, microsecond=0
                        )
                        key = (bucket_hr, ev_type, unit)
                        cnt, total_q = rollup_agg.get(key, (0, 0.0))
                        rollup_agg[key] = (cnt + 1, total_q + float(qty))

                    # Deterministic sort order prevents lock-ordering deadlocks under concurrency
                    rollup_rows = [
                        {
                            "tenant_id": tenant_id,
                            "bucket_hour": k[0],
                            "event_type": k[1],
                            "unit": k[2],
                            "event_count": v[0],
                            "total_quantity": v[1],
                        }
                        for k, v in sorted(rollup_agg.items())
                    ]
                    r_stmt = pg_insert(UsageHourlyRollup).values(rollup_rows)
                    r_stmt = r_stmt.on_conflict_do_update(
                        index_elements=["tenant_id", "bucket_hour", "event_type", "unit"],
                        set_={
                            "event_count": UsageHourlyRollup.event_count
                            + r_stmt.excluded.event_count,
                            "total_quantity": UsageHourlyRollup.total_quantity
                            + r_stmt.excluded.total_quantity,
                        },
                    )
                    await session.execute(r_stmt)

                    daily_agg: dict[tuple[datetime, str, str], tuple[int, float]] = {}
                    for (b_hr, ev_type, unit), (cnt, total_q) in rollup_agg.items():
                        b_day = b_hr.replace(hour=0, minute=0, second=0, microsecond=0)
                        dk = (b_day, ev_type, unit)
                        dc, dq = daily_agg.get(dk, (0, 0.0))
                        daily_agg[dk] = (dc + cnt, dq + total_q)

                    daily_rows = [
                        {
                            "tenant_id": tenant_id,
                            "bucket_day": k[0],
                            "event_type": k[1],
                            "unit": k[2],
                            "event_count": v[0],
                            "total_quantity": v[1],
                        }
                        for k, v in sorted(daily_agg.items())
                    ]
                    d_stmt = pg_insert(UsageDailyRollup).values(daily_rows)
                    d_stmt = d_stmt.on_conflict_do_update(
                        index_elements=["tenant_id", "bucket_day", "event_type", "unit"],
                        set_={
                            "event_count": UsageDailyRollup.event_count
                            + d_stmt.excluded.event_count,
                            "total_quantity": UsageDailyRollup.total_quantity
                            + d_stmt.excluded.total_quantity,
                        },
                    )
                    await session.execute(d_stmt)

                await session.execute(
                    update(IngestionRecord)
                    .where(
                        IngestionRecord.tenant_id == tenant_id,
                        IngestionRecord.event_id.in_(valid_event_ids),
                    )
                    .values(status="persisted", persisted_at=now)
                )
                await increment_stage_rollup(
                    session, tenant_id, "persisted", len(valid_rows)
                )

            if failed_payloads:
                total_failed += len(failed_payloads)
                failed_ids = [str(p["event_id"]) for p, _ in failed_payloads]
                first_reason = failed_payloads[0][1]
                await session.execute(
                    update(IngestionRecord)
                    .where(
                        IngestionRecord.tenant_id == tenant_id,
                        IngestionRecord.event_id.in_(failed_ids),
                    )
                    .values(
                        status="dead_lettered",
                        error_message=first_reason,
                        failed_at=now,
                    )
                )
                session.add_all(
                    [
                        DlqEvent(
                            tenant_id=tenant_id,
                            event_id=str(p["event_id"]),
                            event_type=str(p["event_type"]),
                            payload=p,
                            error_reason=reason,
                        )
                        for p, reason in failed_payloads
                    ]
                )
                await increment_stage_rollup(
                    session, tenant_id, "dead_lettered", len(failed_payloads)
                )

    return total_persisted, total_failed


async def persist_or_dlq_event(
    payload: dict[str, Any],
    inject_failure_reason: Optional[str] = None,
) -> str:
    """Single-event compatibility wrapper over batch persistence."""
    persisted, _ = await persist_events_batch(
        [payload], inject_failure_reason=inject_failure_reason
    )
    return "persisted" if persisted > 0 else "dead_lettered"
