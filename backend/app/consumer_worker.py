import asyncio
from datetime import datetime, timezone
import json
import logging
import os
import socket

from aiokafka import AIOKafkaConsumer
from sqlalchemy.dialects.postgresql import insert as pg_insert

from app.config import get_settings
from app.database import open_rls_session
from app.kafka_service import kafka_service, persist_events_batch
from app.models import ConsumerHeartbeat

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("meterflow.consumer")


async def update_heartbeat(
    consumer_id: str,
    consumer_group: str,
    status: str,
    processed: int,
    failed: int,
) -> None:
    now = datetime.now(timezone.utc)
    async with open_rls_session(role="platform_admin") as session:
        stmt = (
            pg_insert(ConsumerHeartbeat)
            .values(
                consumer_id=consumer_id,
                consumer_group=consumer_group,
                status=status,
                processed_count=processed,
                failed_count=failed,
                last_lag=0,
                last_heartbeat_at=now,
            )
            .on_conflict_do_update(
                index_elements=["consumer_id"],
                set_={
                    "status": status,
                    "processed_count": processed,
                    "failed_count": failed,
                    "last_heartbeat_at": now,
                },
            )
        )
        await session.execute(stmt)


async def run_consumer() -> None:
    settings = get_settings()
    consumer_id = f"worker-{socket.gethostname()}-{os.getpid()}"
    processed = 0
    failed = 0

    consumer = AIOKafkaConsumer(
        settings.KAFKA_EVENTS_TOPIC,
        bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
        group_id=settings.KAFKA_CONSUMER_GROUP,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )

    while True:
        try:
            await consumer.start()
            await kafka_service.start()
            logger.info("Consumer %s started on topic %s", consumer_id, settings.KAFKA_EVENTS_TOPIC)
            break
        except Exception as exc:
            logger.warning("Waiting for Kafka broker (%s): %s", settings.KAFKA_BOOTSTRAP_SERVERS, exc)
            await update_heartbeat(
                consumer_id, settings.KAFKA_CONSUMER_GROUP, "reconnecting", processed, failed
            )
            await asyncio.sleep(3)

    last_hb = datetime.now(timezone.utc)
    await update_heartbeat(consumer_id, settings.KAFKA_CONSUMER_GROUP, "healthy", processed, failed)

    try:
        while True:
            batches = await consumer.getmany(timeout_ms=50, max_records=1000)
            payloads = []
            for _tp, msgs in batches.items():
                for msg in msgs:
                    payloads.append(msg.value)

            if payloads:
                try:
                    ok_cnt, fail_cnt = await persist_events_batch(payloads)
                    processed += ok_cnt
                    failed += fail_cnt
                except Exception as exc:
                    logger.exception("Error processing Kafka micro-batch: %s", exc)
                    failed += len(payloads)
                    try:
                        await persist_events_batch(
                            payloads, inject_failure_reason=str(exc)
                        )
                    except Exception:
                        pass

            now = datetime.now(timezone.utc)
            if (now - last_hb).total_seconds() >= 5:
                await update_heartbeat(
                    consumer_id, settings.KAFKA_CONSUMER_GROUP, "healthy", processed, failed
                )
                last_hb = now
    finally:
        await consumer.stop()
        await kafka_service.stop()


if __name__ == "__main__":
    asyncio.run(run_consumer())
