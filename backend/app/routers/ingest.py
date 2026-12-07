import asyncio
from datetime import datetime, timezone
import uuid

from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy import update

from app.config import get_settings
from app.database import open_rls_session
from app.kafka_service import (
    increment_stage_rollup,
    kafka_service,
    persist_events_batch,
)
from app.models import DlqEvent, IngestionRecord
from app.schemas import IngestBatchRequest, IngestBatchResponse, IngestEventResult
from app.security import AuthenticatedApiKey, authenticate_api_key

router = APIRouter(prefix="/api/v1/ingest", tags=["ingestion"])


@router.post("/events", response_model=IngestBatchResponse, status_code=status.HTTP_202_ACCEPTED)
async def ingest_events(
    payload: IngestBatchRequest,
    api_key: AuthenticatedApiKey = Depends(authenticate_api_key),
) -> IngestBatchResponse:
    """High-concurrency batch usage event ingestion authenticated strictly via X-API-Key.

    Tenant ID is derived exclusively from the verified API key. Any mismatched
    tenant_id in the payload is rejected with 403 Forbidden.
    """
    if payload.tenant_id is not None and payload.tenant_id != str(api_key.tenant_id):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Cross-tenant ingestion rejected: batch tenant_id does not match API key",
        )
    for item in payload.events:
        if item.tenant_id is not None and item.tenant_id != str(api_key.tenant_id):
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="Cross-tenant ingestion rejected: event tenant_id does not match API key",
            )

    settings = get_settings()
    now = datetime.now(timezone.utc)

    # Stage 1: Record all accepted events in ONE single DB transaction
    accepted_records = [
        IngestionRecord(
            id=uuid.uuid4(),
            tenant_id=api_key.tenant_id,
            event_id=item.event_id,
            event_type=item.event_type,
            status="accepted_by_api",
            source="api_key",
            accepted_at=now,
        )
        for item in payload.events
    ]
    async with open_rls_session(role="ingest_worker", tenant_id=api_key.tenant_id) as session:
        session.add_all(accepted_records)
        if settings.KAFKA_ENABLED:
            await increment_stage_rollup(
                session, api_key.tenant_id, "accepted_by_api", len(accepted_records)
            )

    event_messages = [
        {
            "tenant_id": str(api_key.tenant_id),
            "api_key_id": str(api_key.api_key_id),
            "event_id": item.event_id,
            "event_type": item.event_type,
            "quantity": item.quantity,
            "unit": item.unit,
            "attributes": item.attributes,
            "occurred_at": item.occurred_at.isoformat(),
            "ingested_at": now.isoformat(),
        }
        for item in payload.events
    ]

    if not settings.KAFKA_ENABLED:
        persisted, failed = await persist_events_batch(event_messages)
        results = [
            IngestEventResult(event_id=item.event_id, status="persisted")
            for item in payload.events
        ]
        return IngestBatchResponse(
            accepted=len(payload.events),
            acked_by_kafka=0,
            persisted=persisted,
            failed=failed,
            results=results,
        )

    # Kafka-enabled concurrent publish
    publish_tasks = [
        kafka_service.publish_event(
            topic=settings.KAFKA_EVENTS_TOPIC,
            key=str(api_key.tenant_id),
            payload=msg,
        )
        for msg in event_messages
    ]
    outcomes = await asyncio.gather(*publish_tasks, return_exceptions=True)

    acked_ids: list[str] = []
    failed_items: list[tuple[dict, str]] = []
    results: list[IngestEventResult] = []
    last_meta = None

    for item, msg, outcome in zip(payload.events, event_messages, outcomes):
        if isinstance(outcome, Exception):
            failed_items.append((msg, f"Kafka publish error: {outcome}"))
            results.append(
                IngestEventResult(
                    event_id=item.event_id,
                    status="failed",
                    error=str(outcome),
                )
            )
        else:
            topic, partition, offset = outcome
            last_meta = (topic, partition, offset)
            acked_ids.append(item.event_id)
            results.append(
                IngestEventResult(
                    event_id=item.event_id,
                    status="acked_by_kafka",
                    kafka_topic=topic,
                    kafka_partition=partition,
                    kafka_offset=offset,
                )
            )

    async with open_rls_session(role="ingest_worker", tenant_id=api_key.tenant_id) as session:
        if acked_ids and last_meta:
            await session.execute(
                update(IngestionRecord)
                .where(
                    IngestionRecord.tenant_id == api_key.tenant_id,
                    IngestionRecord.event_id.in_(acked_ids),
                )
                .values(
                    status="acked_by_kafka",
                    kafka_topic=last_meta[0],
                    kafka_partition=last_meta[1],
                    kafka_offset=last_meta[2],
                    kafka_acked_at=datetime.now(timezone.utc),
                )
            )
            await increment_stage_rollup(
                session, api_key.tenant_id, "acked_by_kafka", len(acked_ids)
            )
        if failed_items:
            f_ids = [m["event_id"] for m, _ in failed_items]
            await session.execute(
                update(IngestionRecord)
                .where(
                    IngestionRecord.tenant_id == api_key.tenant_id,
                    IngestionRecord.event_id.in_(f_ids),
                )
                .values(
                    status="failed",
                    error_message=failed_items[0][1],
                    failed_at=datetime.now(timezone.utc),
                )
            )
            session.add_all(
                [
                    DlqEvent(
                        tenant_id=api_key.tenant_id,
                        event_id=m["event_id"],
                        event_type=m["event_type"],
                        payload=m,
                        error_reason=err,
                    )
                    for m, err in failed_items
                ]
            )
            await increment_stage_rollup(
                session, api_key.tenant_id, "failed", len(failed_items)
            )

    return IngestBatchResponse(
        accepted=len(payload.events),
        acked_by_kafka=len(acked_ids),
        persisted=0,
        failed=len(failed_items),
        results=results,
    )
