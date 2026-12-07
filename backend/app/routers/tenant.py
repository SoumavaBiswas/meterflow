from datetime import datetime, timedelta, timezone
from typing import Optional
import uuid

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy import desc, func, select

from app.database import open_rls_session
from app.models import (
    ApiKey,
    IngestionRecord,
    IngestionStageRollup,
    Tenant,
    UsageEvent,
    UsageHourlyRollup,
)
from app.schemas import (
    ApiKeyCreateRequest,
    ApiKeyCreatedResponse,
    ApiKeyResponse,
    ApiKeyRevokeRequest,
    IngestionRecordOut,
    IngestionStageCounts,
    PaginatedEventsResponse,
    TenantAccountResponse,
    TenantAnalyticsResponse,
    TenantIngestionActivityResponse,
    TenantOverviewResponse,
    TimeSeriesPoint,
    UnitAggregation,
    UsageEventOut,
)
from app.security import (
    AuthenticatedUser,
    assert_no_cross_tenant_body_override,
    generate_api_key_secret,
    require_tenant_user,
)

router = APIRouter(prefix="/api/v1/tenant", tags=["tenant"])


async def _compute_stage_counts(session, tenant_id: uuid.UUID) -> IngestionStageCounts:
    rollup_rows = (
        await session.execute(
            select(
                IngestionStageRollup.status,
                func.coalesce(func.sum(IngestionStageRollup.record_count), 0),
            )
            .where(IngestionStageRollup.tenant_id == tenant_id)
            .group_by(IngestionStageRollup.status)
        )
    ).all()
    if rollup_rows:
        counts = {row[0]: int(row[1]) for row in rollup_rows}
    else:
        rows = (
            await session.execute(
                select(IngestionRecord.status, func.count(IngestionRecord.id))
                .where(IngestionRecord.tenant_id == tenant_id)
                .group_by(IngestionRecord.status)
            )
        ).all()
        counts = {row[0]: int(row[1]) for row in rows}
    return IngestionStageCounts(
        accepted_by_api=counts.get("accepted_by_api", 0),
        acked_by_kafka=counts.get("acked_by_kafka", 0),
        persisted=counts.get("persisted", 0),
        failed=counts.get("failed", 0),
        dead_lettered=counts.get("dead_lettered", 0),
    )


@router.get("/overview", response_model=TenantOverviewResponse)
async def get_tenant_overview(
    user: AuthenticatedUser = Depends(require_tenant_user),
) -> TenantOverviewResponse:
    tenant_id = user.tenant_id
    now = datetime.now(timezone.utc)
    month_start = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    trend_start = now - timedelta(days=14)

    async with open_rls_session(role="tenant_user", tenant_id=tenant_id) as session:
        total_events = int(
            (
                await session.execute(
                    select(
                        func.coalesce(func.sum(UsageHourlyRollup.event_count), 0)
                    ).where(UsageHourlyRollup.tenant_id == tenant_id)
                )
            ).scalar_one()
        )
        current_period_events = int(
            (
                await session.execute(
                    select(
                        func.coalesce(func.sum(UsageHourlyRollup.event_count), 0)
                    ).where(
                        UsageHourlyRollup.tenant_id == tenant_id,
                        UsageHourlyRollup.bucket_hour >= month_start,
                    )
                )
            ).scalar_one()
        )
        active_api_keys_count = int(
            (
                await session.execute(
                    select(func.count(ApiKey.id)).where(
                        ApiKey.tenant_id == tenant_id,
                        ApiKey.is_revoked.is_(False),
                    )
                )
            ).scalar_one()
        )

        agg_rows = (
            await session.execute(
                select(
                    UsageHourlyRollup.unit,
                    UsageHourlyRollup.event_type,
                    func.coalesce(func.sum(UsageHourlyRollup.event_count), 0).label("event_count"),
                    func.coalesce(func.sum(UsageHourlyRollup.total_quantity), 0).label("total_quantity"),
                )
                .where(UsageHourlyRollup.tenant_id == tenant_id)
                .group_by(UsageHourlyRollup.unit, UsageHourlyRollup.event_type)
                .order_by(desc("event_count"))
            )
        ).all()
        usage_by_event_type = [
            UnitAggregation(
                unit=r[0],
                event_type=r[1],
                event_count=int(r[2]),
                total_quantity=float(r[3]),
            )
            for r in agg_rows
        ]

        day_bucket = func.date_trunc("day", UsageHourlyRollup.bucket_hour).label("bucket")
        trend_rows = (
            await session.execute(
                select(
                    day_bucket,
                    func.coalesce(func.sum(UsageHourlyRollup.event_count), 0).label("event_count"),
                    func.coalesce(func.sum(UsageHourlyRollup.total_quantity), 0).label("total_quantity"),
                )
                .where(
                    UsageHourlyRollup.tenant_id == tenant_id,
                    UsageHourlyRollup.bucket_hour >= trend_start,
                )
                .group_by(day_bucket)
                .order_by(day_bucket)
            )
        ).all()
        usage_trends = [
            TimeSeriesPoint(
                bucket=r[0].strftime("%Y-%m-%d"),
                event_count=int(r[1]),
                total_quantity=float(r[2]),
            )
            for r in trend_rows
        ]

        recent_event_rows = (
            await session.execute(
                select(UsageEvent)
                .where(UsageEvent.tenant_id == tenant_id)
                .order_by(desc(UsageEvent.occurred_at))
                .limit(8)
            )
        ).scalars().all()
        recent_events = [
            UsageEventOut(
                id=e.id,
                tenant_id=e.tenant_id,
                tenant_name=user.tenant_name,
                event_id=e.event_id,
                event_type=e.event_type,
                quantity=float(e.quantity),
                unit=e.unit,
                attributes=e.attributes,
                occurred_at=e.occurred_at,
                ingested_at=e.ingested_at,
                persisted_at=e.persisted_at,
            )
            for e in recent_event_rows
        ]

        failure_rows = (
            await session.execute(
                select(IngestionRecord)
                .where(
                    IngestionRecord.tenant_id == tenant_id,
                    IngestionRecord.status.in_(["failed", "dead_lettered"]),
                )
                .order_by(desc(IngestionRecord.accepted_at))
                .limit(6)
            )
        ).scalars().all()
        recent_failures = [
            IngestionRecordOut(
                id=r.id,
                tenant_id=r.tenant_id,
                event_id=r.event_id,
                event_type=r.event_type,
                status=r.status,
                source=r.source,
                kafka_topic=r.kafka_topic,
                kafka_partition=r.kafka_partition,
                kafka_offset=r.kafka_offset,
                error_message=r.error_message,
                accepted_at=r.accepted_at,
                kafka_acked_at=r.kafka_acked_at,
                persisted_at=r.persisted_at,
                failed_at=r.failed_at,
            )
            for r in failure_rows
        ]

        stage_counts = await _compute_stage_counts(session, tenant_id)
        recent_failures_count = stage_counts.failed + stage_counts.dead_lettered

    return TenantOverviewResponse(
        tenant_id=tenant_id,
        tenant_name=user.tenant_name or "",
        tenant_slug=user.tenant_slug or "",
        plan=user.tenant_plan or "starter",
        status=user.tenant_status or "active",
        monthly_quota_events=user.monthly_quota_events or 100_000,
        current_period_events=current_period_events,
        total_events=total_events,
        recent_failures_count=recent_failures_count,
        active_api_keys_count=active_api_keys_count,
        usage_by_event_type=usage_by_event_type,
        usage_trends=usage_trends,
        recent_events=recent_events,
        recent_failures=recent_failures,
        ingestion_activity=stage_counts,
    )


@router.get("/analytics", response_model=TenantAnalyticsResponse)
async def get_tenant_analytics(
    start_date: Optional[datetime] = Query(default=None),
    end_date: Optional[datetime] = Query(default=None),
    event_type: Optional[str] = Query(default=None),
    granularity: str = Query(default="day", pattern="^(hour|day)$"),
    user: AuthenticatedUser = Depends(require_tenant_user),
) -> TenantAnalyticsResponse:
    tenant_id = user.tenant_id
    filters = [UsageHourlyRollup.tenant_id == tenant_id]
    if start_date:
        filters.append(UsageHourlyRollup.bucket_hour >= start_date.replace(minute=0, second=0, microsecond=0))
    if end_date:
        filters.append(UsageHourlyRollup.bucket_hour <= end_date)
    if event_type:
        filters.append(UsageHourlyRollup.event_type == event_type)

    async with open_rls_session(role="tenant_user", tenant_id=tenant_id) as session:
        total_events = int(
            (
                await session.execute(
                    select(func.coalesce(func.sum(UsageHourlyRollup.event_count), 0)).where(
                        *filters
                    )
                )
            ).scalar_one()
        )

        agg_rows = (
            await session.execute(
                select(
                    UsageHourlyRollup.unit,
                    UsageHourlyRollup.event_type,
                    func.coalesce(func.sum(UsageHourlyRollup.event_count), 0).label("event_count"),
                    func.coalesce(func.sum(UsageHourlyRollup.total_quantity), 0).label("total_quantity"),
                )
                .where(*filters)
                .group_by(UsageHourlyRollup.unit, UsageHourlyRollup.event_type)
                .order_by(UsageHourlyRollup.unit, desc("total_quantity"))
            )
        ).all()
        aggregations_by_unit = [
            UnitAggregation(
                unit=r[0],
                event_type=r[1],
                event_count=int(r[2]),
                total_quantity=float(r[3]),
            )
            for r in agg_rows
        ]

        bucket_expr = (
            UsageHourlyRollup.bucket_hour
            if granularity == "hour"
            else func.date_trunc("day", UsageHourlyRollup.bucket_hour)
        ).label("bucket")
        ts_rows = (
            await session.execute(
                select(
                    bucket_expr,
                    UsageHourlyRollup.unit,
                    func.coalesce(func.sum(UsageHourlyRollup.event_count), 0).label("event_count"),
                    func.coalesce(func.sum(UsageHourlyRollup.total_quantity), 0).label("total_quantity"),
                )
                .where(*filters)
                .group_by(bucket_expr, UsageHourlyRollup.unit)
                .order_by(bucket_expr)
            )
        ).all()
        fmt = "%Y-%m-%d %H:00" if granularity == "hour" else "%Y-%m-%d"
        time_series = [
            TimeSeriesPoint(
                bucket=r[0].strftime(fmt),
                unit=r[1],
                event_count=int(r[2]),
                total_quantity=float(r[3]),
            )
            for r in ts_rows
        ]

        available_types = list(
            (
                await session.execute(
                    select(UsageHourlyRollup.event_type)
                    .where(UsageHourlyRollup.tenant_id == tenant_id)
                    .distinct()
                    .order_by(UsageHourlyRollup.event_type)
                )
            )
            .scalars()
            .all()
        )

    return TenantAnalyticsResponse(
        aggregations_by_unit=aggregations_by_unit,
        time_series=time_series,
        available_event_types=available_types,
        total_events=total_events,
    )


@router.get("/events", response_model=PaginatedEventsResponse)
async def list_tenant_events(
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=100),
    event_type: Optional[str] = Query(default=None),
    start_date: Optional[datetime] = Query(default=None),
    end_date: Optional[datetime] = Query(default=None),
    user: AuthenticatedUser = Depends(require_tenant_user),
) -> PaginatedEventsResponse:
    tenant_id = user.tenant_id
    filters = [UsageEvent.tenant_id == tenant_id]
    if event_type:
        filters.append(UsageEvent.event_type == event_type)
    if start_date:
        filters.append(UsageEvent.occurred_at >= start_date)
    if end_date:
        filters.append(UsageEvent.occurred_at <= end_date)

    async with open_rls_session(role="tenant_user", tenant_id=tenant_id) as session:
        if not start_date and not end_date:
            rollup_filters = [UsageHourlyRollup.tenant_id == tenant_id]
            if event_type:
                rollup_filters.append(UsageHourlyRollup.event_type == event_type)
            total = int(
                (
                    await session.execute(
                        select(
                            func.coalesce(func.sum(UsageHourlyRollup.event_count), 0)
                        ).where(*rollup_filters)
                    )
                ).scalar_one()
            )
        else:
            total = int(
                (await session.execute(select(func.count(UsageEvent.id)).where(*filters))).scalar_one()
            )

        rows = (
            await session.execute(
                select(UsageEvent)
                .where(*filters)
                .order_by(desc(UsageEvent.occurred_at))
                .offset((page - 1) * page_size)
                .limit(page_size)
            )
        ).scalars().all()

    return PaginatedEventsResponse(
        items=[
            UsageEventOut(
                id=e.id,
                tenant_id=e.tenant_id,
                tenant_name=user.tenant_name,
                event_id=e.event_id,
                event_type=e.event_type,
                quantity=float(e.quantity),
                unit=e.unit,
                attributes=e.attributes,
                occurred_at=e.occurred_at,
                ingested_at=e.ingested_at,
                persisted_at=e.persisted_at,
            )
            for e in rows
        ],
        total=total,
        page=page,
        page_size=page_size,
    )


@router.get("/events/{event_uuid}", response_model=UsageEventOut)
async def get_tenant_event_detail(
    event_uuid: uuid.UUID,
    user: AuthenticatedUser = Depends(require_tenant_user),
) -> UsageEventOut:
    async with open_rls_session(role="tenant_user", tenant_id=user.tenant_id) as session:
        row = (
            await session.execute(
                select(UsageEvent).where(
                    UsageEvent.id == event_uuid,
                    UsageEvent.tenant_id == user.tenant_id,
                )
            )
        ).scalar_one_or_none()
        if not row:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Event not found")
        return UsageEventOut(
            id=row.id,
            tenant_id=row.tenant_id,
            tenant_name=user.tenant_name,
            event_id=row.event_id,
            event_type=row.event_type,
            quantity=float(row.quantity),
            unit=row.unit,
            attributes=row.attributes,
            occurred_at=row.occurred_at,
            ingested_at=row.ingested_at,
            persisted_at=row.persisted_at,
        )


@router.get("/ingestion", response_model=TenantIngestionActivityResponse)
async def get_tenant_ingestion_activity(
    status_filter: Optional[str] = Query(default=None, alias="status"),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=100),
    user: AuthenticatedUser = Depends(require_tenant_user),
) -> TenantIngestionActivityResponse:
    tenant_id = user.tenant_id
    filters = [IngestionRecord.tenant_id == tenant_id]
    if status_filter:
        filters.append(IngestionRecord.status == status_filter)

    async with open_rls_session(role="tenant_user", tenant_id=tenant_id) as session:
        stage_counts = await _compute_stage_counts(session, tenant_id)
        total = int(
            (
                await session.execute(select(func.count(IngestionRecord.id)).where(*filters))
            ).scalar_one()
        )
        rows = (
            await session.execute(
                select(IngestionRecord)
                .where(*filters)
                .order_by(desc(IngestionRecord.accepted_at))
                .offset((page - 1) * page_size)
                .limit(page_size)
            )
        ).scalars().all()

    return TenantIngestionActivityResponse(
        stage_counts=stage_counts,
        records=[
            IngestionRecordOut(
                id=r.id,
                tenant_id=r.tenant_id,
                event_id=r.event_id,
                event_type=r.event_type,
                status=r.status,
                source=r.source,
                kafka_topic=r.kafka_topic,
                kafka_partition=r.kafka_partition,
                kafka_offset=r.kafka_offset,
                error_message=r.error_message,
                accepted_at=r.accepted_at,
                kafka_acked_at=r.kafka_acked_at,
                persisted_at=r.persisted_at,
                failed_at=r.failed_at,
            )
            for r in rows
        ],
        total=total,
        page=page,
        page_size=page_size,
    )


@router.get("/api-keys", response_model=list[ApiKeyResponse])
async def list_tenant_api_keys(
    user: AuthenticatedUser = Depends(require_tenant_user),
) -> list[ApiKeyResponse]:
    async with open_rls_session(role="tenant_user", tenant_id=user.tenant_id) as session:
        rows = (
            await session.execute(
                select(ApiKey)
                .where(ApiKey.tenant_id == user.tenant_id)
                .order_by(desc(ApiKey.created_at))
            )
        ).scalars().all()
        return [
            ApiKeyResponse(
                id=k.id,
                tenant_id=k.tenant_id,
                tenant_name=user.tenant_name,
                name=k.name,
                key_prefix=k.key_prefix,
                is_revoked=k.is_revoked,
                revoked_at=k.revoked_at,
                last_used_at=k.last_used_at,
                created_at=k.created_at,
            )
            for k in rows
        ]


@router.post("/api-keys", response_model=ApiKeyCreatedResponse, status_code=status.HTTP_201_CREATED)
async def create_tenant_api_key(
    payload: ApiKeyCreateRequest,
    user: AuthenticatedUser = Depends(require_tenant_user),
) -> ApiKeyCreatedResponse:
    assert_no_cross_tenant_body_override(payload.tenant_id, user)
    raw_secret, key_prefix, key_hash = generate_api_key_secret()

    async with open_rls_session(role="tenant_user", tenant_id=user.tenant_id) as session:
        api_key = ApiKey(
            tenant_id=user.tenant_id,
            name=payload.name.strip(),
            key_prefix=key_prefix,
            key_hash=key_hash,
            created_by_user_id=user.id,
        )
        session.add(api_key)
        await session.flush()
        return ApiKeyCreatedResponse(
            id=api_key.id,
            tenant_id=api_key.tenant_id,
            tenant_name=user.tenant_name,
            name=api_key.name,
            key_prefix=api_key.key_prefix,
            is_revoked=api_key.is_revoked,
            revoked_at=api_key.revoked_at,
            last_used_at=api_key.last_used_at,
            created_at=api_key.created_at,
            raw_key=raw_secret,
        )


@router.post("/api-keys/{key_id}/revoke", response_model=ApiKeyResponse)
async def revoke_tenant_api_key(
    key_id: uuid.UUID,
    payload: ApiKeyRevokeRequest,
    user: AuthenticatedUser = Depends(require_tenant_user),
) -> ApiKeyResponse:
    assert_no_cross_tenant_body_override(payload.tenant_id, user)
    async with open_rls_session(role="tenant_user", tenant_id=user.tenant_id) as session:
        api_key = (
            await session.execute(
                select(ApiKey).where(
                    ApiKey.id == key_id,
                    ApiKey.tenant_id == user.tenant_id,
                )
            )
        ).scalar_one_or_none()
        if not api_key:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="API key not found")
        if api_key.is_revoked:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST, detail="API key is already revoked"
            )
        if payload.confirm_prefix.strip() != api_key.key_prefix:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Revocation confirmation prefix does not match key prefix",
            )

        api_key.is_revoked = True
        api_key.revoked_at = datetime.now(timezone.utc)
        api_key.revoked_by_user_id = user.id
        await session.flush()
        return ApiKeyResponse(
            id=api_key.id,
            tenant_id=api_key.tenant_id,
            tenant_name=user.tenant_name,
            name=api_key.name,
            key_prefix=api_key.key_prefix,
            is_revoked=api_key.is_revoked,
            revoked_at=api_key.revoked_at,
            last_used_at=api_key.last_used_at,
            created_at=api_key.created_at,
        )


@router.get("/account", response_model=TenantAccountResponse)
async def get_tenant_account(
    user: AuthenticatedUser = Depends(require_tenant_user),
) -> TenantAccountResponse:
    month_start = datetime.now(timezone.utc).replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    async with open_rls_session(role="tenant_user", tenant_id=user.tenant_id) as session:
        tenant = (
            await session.execute(select(Tenant).where(Tenant.id == user.tenant_id))
        ).scalar_one()
        current_period_events = int(
            (
                await session.execute(
                    select(
                        func.coalesce(func.sum(UsageHourlyRollup.event_count), 0)
                    ).where(
                        UsageHourlyRollup.tenant_id == user.tenant_id,
                        UsageHourlyRollup.bucket_hour >= month_start,
                    )
                )
            ).scalar_one()
        )
        return TenantAccountResponse(
            tenant_id=tenant.id,
            tenant_name=tenant.name,
            tenant_slug=tenant.slug,
            plan=tenant.plan,
            status=tenant.status,
            monthly_quota_events=tenant.monthly_quota_events,
            current_period_events=current_period_events,
            created_at=tenant.created_at,
            user_email=user.email,
            user_full_name=user.full_name,
            user_role=user.role,
        )
