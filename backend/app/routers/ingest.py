from datetime import datetime, timezone
import uuid

from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy.dialects.postgresql import insert as pg_insert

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
        accepted_rows = [
            {
                "id": uuid.uuid4(),
                "tenant_id": api_key.tenant_id,
                "event_id": item.event_id,
                "event_type": item.event_type,
                "status": "accepted_by_api",
                "source": "api_key",
                "accepted_at": now,
            }
            for item in payload.events
        ]
        async with open_rls_session(role="ingest_worker", tenant_id=api_key.tenant_id) as session:
            await session.execute(pg_insert(IngestionRecord).values(accepted_rows))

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

    # Kafka-enabled: pipeline entire batch in 1 broker round-trip, then 1 bulk Core INSERT
    outcomes = await kafka_service.publish_batch(
        topic=settings.KAFKA_EVENTS_TOPIC,
        key=str(api_key.tenant_id),
        payloads=event_messages,
    )

    acked_at = datetime.now(timezone.utc)
    record_rows = []
    dlq_rows = []
    results: list[IngestEventResult] = []
    acked_count = 0
    failed_count = 0

    for item, msg, outcome in zip(payload.events, event_messages, outcomes):
        if isinstance(outcome, Exception):
            failed_count += 1
            err_msg = f"Kafka publish error: {outcome}"
            record_rows.append(
                {
                    "id": uuid.uuid4(),
                    "tenant_id": api_key.tenant_id,
                    "event_id": item.event_id,
                    "event_type": item.event_type,
                    "status": "failed",
                    "source": "api_key",
                    "error_message": err_msg,
                    "accepted_at": now,
                    "failed_at": acked_at,
                }
            )
            dlq_rows.append(
                {
                    "id": uuid.uuid4(),
                    "tenant_id": api_key.tenant_id,
                    "event_id": item.event_id,
                    "event_type": item.event_type,
                    "payload": msg,
                    "error_reason": err_msg,
                }
            )
            results.append(
                IngestEventResult(
                    event_id=item.event_id,
                    status="failed",
                    error=str(outcome),
                )
            )
        else:
            topic, partition, offset = outcome
            acked_count += 1
            record_rows.append(
                {
                    "id": uuid.uuid4(),
                    "tenant_id": api_key.tenant_id,
                    "event_id": item.event_id,
                    "event_type": item.event_type,
                    "status": "acked_by_kafka",
                    "source": "api_key",
                    "kafka_topic": topic,
                    "kafka_partition": partition,
                    "kafka_offset": offset,
                    "accepted_at": now,
                    "kafka_acked_at": acked_at,
                }
            )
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
        if record_rows:
            await session.execute(pg_insert(IngestionRecord).values(record_rows))
        if acked_count:
            await increment_stage_rollup(
                session, api_key.tenant_id, "acked_by_kafka", acked_count
            )
        if dlq_rows:
            await session.execute(pg_insert(DlqEvent).values(dlq_rows))
            await increment_stage_rollup(
                session, api_key.tenant_id, "failed", failed_count
            )

    return IngestBatchResponse(
        accepted=len(payload.events),
        acked_by_kafka=acked_count,
        persisted=0,
        failed=failed_count,
        results=results,
    )
