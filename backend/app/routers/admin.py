import asyncio
from datetime import datetime, timedelta, timezone
import random
import time
from typing import Optional
import uuid

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from sqlalchemy import desc, func, select, text

from app.audit import record_admin_audit
from app.config import PLAN_DEFAULT_QUOTAS, get_settings
from app.database import open_rls_session
from app.kafka_service import kafka_service, persist_events_batch, persist_or_dlq_event
from app.models import (
    AdminAuditLog,
    ApiKey,
    ConsumerHeartbeat,
    DlqEvent,
    IngestionRecord,
    IngestionStageRollup,
    Tenant,
    UsageDailyRollup,
    UsageEvent,
    UsageHourlyRollup,
    User,
)
from app.schemas import (
    AdminKafkaStatusResponse,
    AdminOverviewResponse,
    AdminSystemHealthResponse,
    ApiKeyCreateRequest,
    ApiKeyCreatedResponse,
    ApiKeyResponse,
    ApiKeyRevokeRequest,
    IngestionStageCounts,
    PaginatedEventsResponse,
    PerformanceSimRequest,
    PerformanceSimResponse,
    TenantAnalyticsResponse,
    TenantCreateRequest,
    TenantSummaryOut,
    TenantUpdateRequest,
    TimeSeriesPoint,
    UnitAggregation,
    UsageEventOut,
)
from app.security import (
    AuthenticatedUser,
    generate_api_key_secret,
    require_platform_admin,
)

router = APIRouter(prefix="/api/v1/admin", tags=["admin"])


def _format_bytes(num_bytes: int) -> str:
    value = float(num_bytes)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if value < 1024.0:
            return f"{value:.1f} {unit}"
        value /= 1024.0
    return f"{value:.1f} PB"


@router.get("/overview", response_model=AdminOverviewResponse)
async def get_admin_overview(
    request: Request,
    admin: AuthenticatedUser = Depends(require_platform_admin),
) -> AdminOverviewResponse:
    now = datetime.now(timezone.utc)
    recent_window = now - timedelta(minutes=15)
    trend_start = now - timedelta(days=14)
    lag_info = await kafka_service.get_broker_lag_info()

    async with open_rls_session(role="platform_admin") as session:
        total_tenants = int((await session.execute(select(func.count(Tenant.id)))).scalar_one())
        active_tenants = int(
            (
                await session.execute(
                    select(func.count(Tenant.id)).where(Tenant.status == "active")
                )
            ).scalar_one()
        )
        dist_rows = (
            await session.execute(
                select(
                    UsageDailyRollup.unit,
                    UsageDailyRollup.event_type,
                    func.coalesce(func.sum(UsageDailyRollup.event_count), 0).label("event_count"),
                    func.coalesce(func.sum(UsageDailyRollup.total_quantity), 0).label("total_quantity"),
                )
                .group_by(UsageDailyRollup.unit, UsageDailyRollup.event_type)
                .order_by(desc("event_count"))
            )
        ).all()
        event_type_distribution = [
            UnitAggregation(
                unit=r[0],
                event_type=r[1],
                event_count=int(r[2]),
                total_quantity=float(r[3]),
            )
            for r in dist_rows
        ]
        total_persisted = sum(u.event_count for u in event_type_distribution)
        recent_events_count = int(
            (
                await session.execute(
                    select(func.count(UsageEvent.id)).where(
                        UsageEvent.persisted_at >= recent_window
                    )
                )
            ).scalar_one()
        )
        ingestion_throughput_eps = round(recent_events_count / 900.0, 3)

        db_size_bytes = int(
            (await session.execute(text("SELECT pg_database_size(current_database())"))).scalar_one()
        )

        stage_rows = (
            await session.execute(
                select(
                    IngestionStageRollup.status,
                    func.coalesce(func.sum(IngestionStageRollup.record_count), 0),
                )
                .where(IngestionStageRollup.status.in_(["failed", "dead_lettered"]))
                .group_by(IngestionStageRollup.status)
            )
        ).all()
        if stage_rows:
            failed_events_count = sum(int(r[1]) for r in stage_rows)
        else:
            failed_events_count = int(
                (
                    await session.execute(
                        select(func.count(IngestionRecord.id)).where(
                            IngestionRecord.status.in_(["failed", "dead_lettered"])
                        )
                    )
                ).scalar_one()
            )
        dlq_events_count = int(
            (
                await session.execute(
                    select(func.count(DlqEvent.id)).where(DlqEvent.resolved.is_(False))
                )
            ).scalar_one()
        )

        heartbeats = (await session.execute(select(ConsumerHeartbeat))).scalars().all()
        if not heartbeats:
            consumer_health_status = "no_workers" if get_settings().KAFKA_ENABLED else "direct_mode"
        elif any(
            (now - hb.last_heartbeat_at).total_seconds() < 30 and hb.status == "healthy"
            for hb in heartbeats
        ):
            consumer_health_status = "healthy"
        else:
            consumer_health_status = "degraded"

        ts_rows = (
            await session.execute(
                select(
                    UsageDailyRollup.bucket_day,
                    func.coalesce(func.sum(UsageDailyRollup.event_count), 0).label("event_count"),
                    func.coalesce(func.sum(UsageDailyRollup.total_quantity), 0).label("total_quantity"),
                )
                .where(
                    UsageDailyRollup.bucket_day >= trend_start.replace(hour=0, minute=0, second=0, microsecond=0)
                )
                .group_by(UsageDailyRollup.bucket_day)
                .order_by(UsageDailyRollup.bucket_day)
            )
        ).all()
        events_over_time = [
            TimeSeriesPoint(
                bucket=r[0].strftime("%Y-%m-%d"),
                event_count=int(r[1]),
                total_quantity=float(r[2]),
            )
            for r in ts_rows
        ]

        rollup_by_tenant = (
            select(
                UsageDailyRollup.tenant_id.label("tenant_id"),
                func.coalesce(func.sum(UsageDailyRollup.event_count), 0).label("event_count"),
            )
            .group_by(UsageDailyRollup.tenant_id)
            .subquery()
        )
        top_rows = (
            await session.execute(
                select(
                    Tenant.id,
                    Tenant.name,
                    Tenant.slug,
                    Tenant.plan,
                    func.coalesce(rollup_by_tenant.c.event_count, 0).label("event_count"),
                )
                .outerjoin(rollup_by_tenant, rollup_by_tenant.c.tenant_id == Tenant.id)
                .order_by(desc("event_count"))
                .limit(6)
            )
        ).all()
        top_tenants = [
            {
                "tenant_id": str(r[0]),
                "name": r[1],
                "slug": r[2],
                "plan": r[3],
                "event_count": int(r[4]),
            }
            for r in top_rows
        ]

        plan_rows = (
            await session.execute(
                select(Tenant.plan, func.count(Tenant.id))
                .group_by(Tenant.plan)
                .order_by(Tenant.plan)
            )
        ).all()
        plan_distribution = [{"plan": r[0], "count": int(r[1])} for r in plan_rows]

        await record_admin_audit(
            session,
            admin=admin,
            action="view_platform_overview",
            resource_type="platform",
            request=request,
        )

    return AdminOverviewResponse(
        total_tenants=total_tenants,
        active_tenants=active_tenants,
        total_persisted_events=total_persisted,
        ingestion_throughput_eps=ingestion_throughput_eps,
        kafka_consumer_lag=int(lag_info["total_lag"]),
        consumer_health_status=consumer_health_status,
        database_size_bytes=db_size_bytes,
        database_health_status="healthy",
        failed_events_count=failed_events_count,
        dlq_events_count=dlq_events_count,
        events_over_time=events_over_time,
        event_type_distribution=event_type_distribution,
        top_tenants_by_volume=top_tenants,
        plan_distribution=plan_distribution,
    )


@router.get("/tenants", response_model=list[TenantSummaryOut])
async def list_tenants(
    request: Request,
    search: Optional[str] = Query(default=None),
    plan: Optional[str] = Query(default=None),
    status_filter: Optional[str] = Query(default=None, alias="status"),
    admin: AuthenticatedUser = Depends(require_platform_admin),
) -> list[TenantSummaryOut]:
    month_start = datetime.now(timezone.utc).replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    filters = []
    if search:
        pattern = f"%{search.strip()}%"
        filters.append((Tenant.name.ilike(pattern)) | (Tenant.slug.ilike(pattern)))
    if plan:
        filters.append(Tenant.plan == plan)
    if status_filter:
        filters.append(Tenant.status == status_filter)

    async with open_rls_session(role="platform_admin") as session:
        tenants = (
            await session.execute(
                select(Tenant).where(*filters).order_by(desc(Tenant.created_at))
            )
        ).scalars().all()

        event_counts = dict(
            (
                await session.execute(
                    select(
                        UsageDailyRollup.tenant_id,
                        func.coalesce(func.sum(UsageDailyRollup.event_count), 0),
                    ).group_by(UsageDailyRollup.tenant_id)
                )
            ).all()
        )
        period_counts = dict(
            (
                await session.execute(
                    select(
                        UsageDailyRollup.tenant_id,
                        func.coalesce(func.sum(UsageDailyRollup.event_count), 0),
                    )
                    .where(UsageDailyRollup.bucket_day >= month_start)
                    .group_by(UsageDailyRollup.tenant_id)
                )
            ).all()
        )
        key_counts = dict(
            (
                await session.execute(
                    select(ApiKey.tenant_id, func.count(ApiKey.id))
                    .where(ApiKey.is_revoked.is_(False))
                    .group_by(ApiKey.tenant_id)
                )
            ).all()
        )
        user_counts = dict(
            (
                await session.execute(
                    select(User.tenant_id, func.count(User.id))
                    .where(User.tenant_id.is_not(None))
                    .group_by(User.tenant_id)
                )
            ).all()
        )

        await record_admin_audit(
            session,
            admin=admin,
            action="list_tenants",
            resource_type="tenant",
            details={"search": search, "plan": plan, "status": status_filter},
            request=request,
        )

        return [
            TenantSummaryOut(
                id=t.id,
                name=t.name,
                slug=t.slug,
                plan=t.plan,
                status=t.status,
                monthly_quota_events=t.monthly_quota_events,
                total_events=int(event_counts.get(t.id, 0)),
                current_period_events=int(period_counts.get(t.id, 0)),
                active_api_keys=int(key_counts.get(t.id, 0)),
                user_count=int(user_counts.get(t.id, 0)),
                created_at=t.created_at,
            )
            for t in tenants
        ]


@router.post("/tenants", response_model=TenantSummaryOut, status_code=status.HTTP_201_CREATED)
async def create_tenant(
    request: Request,
    payload: TenantCreateRequest,
    admin: AuthenticatedUser = Depends(require_platform_admin),
) -> TenantSummaryOut:
    slug = payload.slug.strip().lower()
    quota = payload.monthly_quota_events or PLAN_DEFAULT_QUOTAS[payload.plan]

    async with open_rls_session(role="platform_admin") as session:
        existing = (
            await session.execute(select(Tenant).where(Tenant.slug == slug))
        ).scalar_one_or_none()
        if existing:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="Tenant slug already exists",
            )

        tenant = Tenant(
            name=payload.name.strip(),
            slug=slug,
            plan=payload.plan,
            status="active",
            monthly_quota_events=quota,
        )
        session.add(tenant)
        await session.flush()

        await record_admin_audit(
            session,
            admin=admin,
            action="create_tenant",
            resource_type="tenant",
            resource_id=str(tenant.id),
            target_tenant_id=tenant.id,
            details={"name": tenant.name, "slug": tenant.slug, "plan": tenant.plan},
            request=request,
        )

        return TenantSummaryOut(
            id=tenant.id,
            name=tenant.name,
            slug=tenant.slug,
            plan=tenant.plan,
            status=tenant.status,
            monthly_quota_events=tenant.monthly_quota_events,
            total_events=0,
            current_period_events=0,
            active_api_keys=0,
            user_count=0,
            created_at=tenant.created_at,
        )


@router.patch("/tenants/{tenant_id}", response_model=TenantSummaryOut)
async def update_tenant(
    tenant_id: uuid.UUID,
    request: Request,
    payload: TenantUpdateRequest,
    admin: AuthenticatedUser = Depends(require_platform_admin),
) -> TenantSummaryOut:
    async with open_rls_session(role="platform_admin") as session:
        tenant = (
            await session.execute(select(Tenant).where(Tenant.id == tenant_id))
        ).scalar_one_or_none()
        if not tenant:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Tenant not found")

        if payload.status in ("suspended", "archived") and payload.status != tenant.status:
            if payload.confirm_slug != tenant.slug:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail=f"Safeguard check failed: confirm_slug must equal '{tenant.slug}' to set status to {payload.status}",
                )

        changes = {}
        if payload.name is not None:
            tenant.name = payload.name.strip()
            changes["name"] = tenant.name
        if payload.plan is not None:
            tenant.plan = payload.plan
            changes["plan"] = tenant.plan
            if payload.monthly_quota_events is None:
                tenant.monthly_quota_events = PLAN_DEFAULT_QUOTAS[payload.plan]
        if payload.monthly_quota_events is not None:
            tenant.monthly_quota_events = payload.monthly_quota_events
            changes["monthly_quota_events"] = tenant.monthly_quota_events
        if payload.status is not None:
            tenant.status = payload.status
            changes["status"] = tenant.status

        await session.flush()

        total_events = int(
            (
                await session.execute(
                    select(
                        func.coalesce(func.sum(UsageDailyRollup.event_count), 0)
                    ).where(UsageDailyRollup.tenant_id == tenant.id)
                )
            ).scalar_one()
        )
        month_start = datetime.now(timezone.utc).replace(day=1, hour=0, minute=0, second=0, microsecond=0)
        period_events = int(
            (
                await session.execute(
                    select(
                        func.coalesce(func.sum(UsageDailyRollup.event_count), 0)
                    ).where(
                        UsageDailyRollup.tenant_id == tenant.id,
                        UsageDailyRollup.bucket_day >= month_start,
                    )
                )
            ).scalar_one()
        )
        active_keys = int(
            (
                await session.execute(
                    select(func.count(ApiKey.id)).where(
                        ApiKey.tenant_id == tenant.id,
                        ApiKey.is_revoked.is_(False),
                    )
                )
            ).scalar_one()
        )
        user_count = int(
            (
                await session.execute(
                    select(func.count(User.id)).where(User.tenant_id == tenant.id)
                )
            ).scalar_one()
        )

        await record_admin_audit(
            session,
            admin=admin,
            action="update_tenant",
            resource_type="tenant",
            resource_id=str(tenant.id),
            target_tenant_id=tenant.id,
            details=changes,
            request=request,
        )

        return TenantSummaryOut(
            id=tenant.id,
            name=tenant.name,
            slug=tenant.slug,
            plan=tenant.plan,
            status=tenant.status,
            monthly_quota_events=tenant.monthly_quota_events,
            total_events=total_events,
            current_period_events=period_events,
            active_api_keys=active_keys,
            user_count=user_count,
            created_at=tenant.created_at,
        )


@router.get("/tenants/{tenant_id}/usage", response_model=TenantAnalyticsResponse)
async def inspect_tenant_usage(
    tenant_id: uuid.UUID,
    request: Request,
    start_date: Optional[datetime] = Query(default=None),
    end_date: Optional[datetime] = Query(default=None),
    event_type: Optional[str] = Query(default=None),
    granularity: str = Query(default="day", pattern="^(hour|day)$"),
    admin: AuthenticatedUser = Depends(require_platform_admin),
) -> TenantAnalyticsResponse:
    async with open_rls_session(role="platform_admin") as session:
        tenant = (
            await session.execute(select(Tenant).where(Tenant.id == tenant_id))
        ).scalar_one_or_none()
        if not tenant:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Tenant not found")

        filters = [UsageHourlyRollup.tenant_id == tenant_id]
        if start_date:
            filters.append(
                UsageHourlyRollup.bucket_hour >= start_date.replace(minute=0, second=0, microsecond=0)
            )
        if end_date:
            filters.append(UsageHourlyRollup.bucket_hour <= end_date)
        if event_type:
            filters.append(UsageHourlyRollup.event_type == event_type)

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

        await record_admin_audit(
            session,
            admin=admin,
            action="inspect_tenant_usage",
            resource_type="tenant_usage",
            resource_id=str(tenant_id),
            target_tenant_id=tenant_id,
            details={"event_type": event_type, "granularity": granularity},
            request=request,
        )

    return TenantAnalyticsResponse(
        aggregations_by_unit=aggregations_by_unit,
        time_series=time_series,
        available_event_types=available_types,
        total_events=total_events,
    )


@router.get("/events", response_model=PaginatedEventsResponse)
async def list_platform_events(
    request: Request,
    tenant_id: Optional[uuid.UUID] = Query(default=None),
    event_type: Optional[str] = Query(default=None),
    start_date: Optional[datetime] = Query(default=None),
    end_date: Optional[datetime] = Query(default=None),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=100),
    admin: AuthenticatedUser = Depends(require_platform_admin),
) -> PaginatedEventsResponse:
    filters = []
    if tenant_id:
        filters.append(UsageEvent.tenant_id == tenant_id)
    if event_type:
        filters.append(UsageEvent.event_type == event_type)
    if start_date:
        filters.append(UsageEvent.occurred_at >= start_date)
    if end_date:
        filters.append(UsageEvent.occurred_at <= end_date)

    async with open_rls_session(role="platform_admin") as session:
        if not start_date and not end_date:
            r_filters = []
            if tenant_id:
                r_filters.append(UsageDailyRollup.tenant_id == tenant_id)
            if event_type:
                r_filters.append(UsageDailyRollup.event_type == event_type)
            total = int(
                (
                    await session.execute(
                        select(
                            func.coalesce(func.sum(UsageDailyRollup.event_count), 0)
                        ).where(*r_filters)
                    )
                ).scalar_one()
            )
        else:
            total = int(
                (await session.execute(select(func.count(UsageEvent.id)).where(*filters))).scalar_one()
            )

        rows = (
            await session.execute(
                select(UsageEvent, Tenant.name)
                .join(Tenant, Tenant.id == UsageEvent.tenant_id)
                .where(*filters)
                .order_by(desc(UsageEvent.occurred_at))
                .offset((page - 1) * page_size)
                .limit(page_size)
            )
        ).all()

        await record_admin_audit(
            session,
            admin=admin,
            action="inspect_platform_events",
            resource_type="usage_event",
            target_tenant_id=tenant_id,
            details={"event_type": event_type, "page": page},
            request=request,
        )

        return PaginatedEventsResponse(
            items=[
                UsageEventOut(
                    id=e.id,
                    tenant_id=e.tenant_id,
                    tenant_name=t_name,
                    event_id=e.event_id,
                    event_type=e.event_type,
                    quantity=float(e.quantity),
                    unit=e.unit,
                    attributes=e.attributes,
                    occurred_at=e.occurred_at,
                    ingested_at=e.ingested_at,
                    persisted_at=e.persisted_at,
                )
                for e, t_name in rows
            ],
            total=total,
            page=page,
            page_size=page_size,
        )


@router.get("/system-health", response_model=AdminSystemHealthResponse)
async def get_system_health(
    request: Request,
    admin: AuthenticatedUser = Depends(require_platform_admin),
) -> AdminSystemHealthResponse:
    async with open_rls_session(role="platform_admin") as session:
        db_size_bytes = int(
            (await session.execute(text("SELECT pg_database_size(current_database())"))).scalar_one()
        )
        active_conns = int(
            (
                await session.execute(
                    text(
                        "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()"
                    )
                )
            ).scalar_one()
        )
        rls_rows = (
            await session.execute(
                text(
                    """
                    SELECT relname, relrowsecurity, relforcerowsecurity
                    FROM pg_class
                    WHERE relnamespace = 'public'::regnamespace
                      AND relkind IN ('r', 'p')
                      AND relname IN (
                          'tenants', 'users', 'usage_events', 'usage_hourly_rollups',
                          'usage_daily_rollups', 'ingestion_stage_rollups', 'ingestion_records',
                          'dlq_events', 'api_keys', 'admin_audit_logs'
                      )
                    ORDER BY relname
                    """
                )
            )
        ).all()
        rls_tables = [
            {
                "table": r[0],
                "rls_enabled": bool(r[1]),
                "rls_forced": bool(r[2]),
            }
            for r in rls_rows
        ]

        rollup_rows = (
            await session.execute(
                select(
                    IngestionStageRollup.status,
                    func.coalesce(func.sum(IngestionStageRollup.record_count), 0),
                ).group_by(IngestionStageRollup.status)
            )
        ).all()
        if rollup_rows:
            counts = {r[0]: int(r[1]) for r in rollup_rows}
        else:
            stage_rows = (
                await session.execute(
                    select(IngestionRecord.status, func.count(IngestionRecord.id)).group_by(
                        IngestionRecord.status
                    )
                )
            ).all()
            counts = {r[0]: int(r[1]) for r in stage_rows}
        stage_counts = IngestionStageCounts(
            accepted_by_api=counts.get("accepted_by_api", 0),
            acked_by_kafka=counts.get("acked_by_kafka", 0),
            persisted=counts.get("persisted", 0),
            failed=counts.get("failed", 0),
            dead_lettered=counts.get("dead_lettered", 0),
        )

        await record_admin_audit(
            session,
            admin=admin,
            action="inspect_system_health",
            resource_type="system",
            request=request,
        )

        audit_rows = (
            await session.execute(
                select(AdminAuditLog).order_by(desc(AdminAuditLog.created_at)).limit(25)
            )
        ).scalars().all()
        recent_audit_logs = [
            {
                "id": str(a.id),
                "admin_email": a.admin_email,
                "action": a.action,
                "resource_type": a.resource_type,
                "resource_id": a.resource_id,
                "target_tenant_id": str(a.target_tenant_id) if a.target_tenant_id else None,
                "details": a.details,
                "ip_address": a.ip_address,
                "created_at": a.created_at.isoformat(),
            }
            for a in audit_rows
        ]

    return AdminSystemHealthResponse(
        database_health="healthy",
        database_size_bytes=db_size_bytes,
        database_size_pretty=_format_bytes(db_size_bytes),
        active_connections=active_conns,
        rls_tables=rls_tables,
        api_status="healthy",
        ingestion_stage_counts=stage_counts,
        recent_audit_logs=recent_audit_logs,
    )


@router.get("/kafka", response_model=AdminKafkaStatusResponse)
async def get_kafka_monitoring(
    request: Request,
    admin: AuthenticatedUser = Depends(require_platform_admin),
) -> AdminKafkaStatusResponse:
    settings = get_settings()
    lag_info = await kafka_service.get_broker_lag_info()

    async with open_rls_session(role="platform_admin") as session:
        hb_cutoff = datetime.now(timezone.utc) - timedelta(minutes=5)
        consumers = (
            await session.execute(
                select(ConsumerHeartbeat)
                .where(ConsumerHeartbeat.last_heartbeat_at >= hb_cutoff)
                .order_by(desc(ConsumerHeartbeat.last_heartbeat_at))
            )
        ).scalars().all()

        dlq_count = int((await session.execute(select(func.count(DlqEvent.id)))).scalar_one())
        unresolved_dlq_count = int(
            (
                await session.execute(
                    select(func.count(DlqEvent.id)).where(DlqEvent.resolved.is_(False))
                )
            ).scalar_one()
        )
        recent_dlq = (
            await session.execute(
                select(DlqEvent, Tenant.name)
                .join(Tenant, Tenant.id == DlqEvent.tenant_id)
                .order_by(desc(DlqEvent.created_at))
                .limit(20)
            )
        ).all()

        await record_admin_audit(
            session,
            admin=admin,
            action="inspect_kafka_monitoring",
            resource_type="kafka",
            request=request,
        )

    return AdminKafkaStatusResponse(
        kafka_enabled=settings.KAFKA_ENABLED,
        broker_reachable=bool(lag_info["broker_reachable"]),
        events_topic=settings.KAFKA_EVENTS_TOPIC,
        dlq_topic=settings.KAFKA_DLQ_TOPIC,
        consumer_group=settings.KAFKA_CONSUMER_GROUP,
        total_lag=int(lag_info["total_lag"]),
        partition_lags=lag_info["partition_lags"],
        consumers=[
            {
                "consumer_id": c.consumer_id,
                "consumer_group": c.consumer_group,
                "status": "healthy"
                if (datetime.now(timezone.utc) - c.last_heartbeat_at).total_seconds() < 30
                and c.status == "healthy"
                else "stale",
                "processed_count": c.processed_count,
                "failed_count": c.failed_count,
                "last_lag": c.last_lag,
                "last_heartbeat_at": c.last_heartbeat_at.isoformat(),
            }
            for c in consumers
        ],
        dlq_count=dlq_count,
        unresolved_dlq_count=unresolved_dlq_count,
        recent_dlq_events=[
            {
                "id": str(d.id),
                "tenant_id": str(d.tenant_id),
                "tenant_name": t_name,
                "event_id": d.event_id,
                "event_type": d.event_type,
                "error_reason": d.error_reason,
                "retry_count": d.retry_count,
                "resolved": d.resolved,
                "created_at": d.created_at.isoformat(),
            }
            for d, t_name in recent_dlq
        ],
    )


@router.post("/kafka/dlq/{dlq_id}/retry")
async def retry_dlq_event(
    dlq_id: uuid.UUID,
    request: Request,
    admin: AuthenticatedUser = Depends(require_platform_admin),
) -> dict[str, str]:
    async with open_rls_session(role="platform_admin") as session:
        dlq = (
            await session.execute(select(DlqEvent).where(DlqEvent.id == dlq_id))
        ).scalar_one_or_none()
        if not dlq:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="DLQ event not found")

        payload = dict(dlq.payload or {})
        payload.pop("_inject_failure", None)
        payload["tenant_id"] = str(dlq.tenant_id)
        payload["event_id"] = dlq.event_id
        payload["event_type"] = dlq.event_type
        payload.setdefault("quantity", 1.0)
        payload.setdefault("unit", "requests")
        payload.setdefault("occurred_at", datetime.now(timezone.utc).isoformat())

        dlq.retry_count += 1
        dlq.resolved = True
        target_tenant_id = dlq.tenant_id

        await record_admin_audit(
            session,
            admin=admin,
            action="retry_dlq_event",
            resource_type="dlq_event",
            resource_id=str(dlq.id),
            target_tenant_id=target_tenant_id,
            details={"event_id": dlq.event_id},
            request=request,
        )

    await persist_or_dlq_event(payload)
    return {"status": "reprocessed", "dlq_id": str(dlq_id)}


@router.post("/performance/run", response_model=PerformanceSimResponse)
async def run_performance_simulation(
    request: Request,
    payload: PerformanceSimRequest,
    admin: AuthenticatedUser = Depends(require_platform_admin),
) -> PerformanceSimResponse:
    """Admin-only synthetic load generator for the Performance Lab."""
    settings = get_settings()
    run_id = f"perf-{uuid.uuid4().hex[:8]}"

    async with open_rls_session(role="platform_admin") as session:
        if payload.target_tenant_id:
            tenant = (
                await session.execute(
                    select(Tenant).where(Tenant.id == payload.target_tenant_id)
                )
            ).scalar_one_or_none()
            if not tenant:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND, detail="Target tenant not found"
                )
            target_tenants = [tenant.id]
        else:
            target_tenants = list(
                (
                    await session.execute(
                        select(Tenant.id).where(Tenant.status == "active")
                    )
                )
                .scalars()
                .all()
            )
            if not target_tenants:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="No active tenants available for simulation",
                )

        await record_admin_audit(
            session,
            admin=admin,
            action="run_performance_simulation",
            resource_type="performance_lab",
            resource_id=run_id,
            target_tenant_id=payload.target_tenant_id,
            details={
                "event_count": payload.event_count,
                "batch_size": payload.batch_size,
                "failure_rate": payload.failure_rate,
            },
            request=request,
        )

    latencies_ms: list[float] = []
    persisted_count = 0
    failed_count = 0
    use_kafka = settings.KAFKA_ENABLED and kafka_service.is_connected
    mode = "kafka_pipeline" if use_kafka else "direct_postgres_batch"
    t0 = time.perf_counter()

    now = datetime.now(timezone.utc)
    all_messages = []
    for idx in range(payload.event_count):
        tenant_id = target_tenants[idx % len(target_tenants)]
        inject_fail = random.random() < payload.failure_rate
        all_messages.append(
            {
                "tenant_id": str(tenant_id),
                "event_id": f"{run_id}-{idx}",
                "event_type": payload.event_type,
                "quantity": round(random.uniform(1.0, 250.0), 2),
                "unit": "operations",
                "attributes": {"run_id": run_id, "synthetic": True, "seq": idx},
                "occurred_at": now.isoformat(),
                "ingested_at": now.isoformat(),
                "_inject_failure": inject_fail,
                "_failure_reason": "Performance Lab injected fault" if inject_fail else None,
            }
        )

    for start in range(0, len(all_messages), payload.batch_size):
        chunk = all_messages[start : start + payload.batch_size]
        b_start = time.perf_counter()
        if use_kafka:
            outcomes = await kafka_service.publish_batch(
                topic=settings.KAFKA_EVENTS_TOPIC,
                key=chunk[0]["tenant_id"],
                payloads=chunk,
            )
            for m, out in zip(chunk, outcomes):
                if isinstance(out, Exception) or m.get("_inject_failure"):
                    failed_count += 1
                else:
                    persisted_count += 1
        else:
            ok_cnt, fail_cnt = await persist_events_batch(chunk)
            persisted_count += ok_cnt
            failed_count += fail_cnt
        latencies_ms.append((time.perf_counter() - b_start) * 1000.0)

    total_ms = max((time.perf_counter() - t0) * 1000.0, 0.01)
    sorted_lat = sorted(latencies_ms)
    p95_idx = min(int(0.95 * len(sorted_lat)), len(sorted_lat) - 1) if sorted_lat else 0

    return PerformanceSimResponse(
        run_id=run_id,
        target_tenant_id=payload.target_tenant_id,
        events_requested=payload.event_count,
        events_persisted=persisted_count,
        events_failed=failed_count,
        duration_ms=round(total_ms, 2),
        throughput_eps=round(payload.event_count / (total_ms / 1000.0), 2),
        avg_latency_ms=round(sum(latencies_ms) / max(len(latencies_ms), 1), 2),
        p95_latency_ms=round(sorted_lat[p95_idx] if sorted_lat else 0.0, 2),
        mode=mode,
    )


@router.get("/api-keys", response_model=list[ApiKeyResponse])
async def list_all_api_keys(
    request: Request,
    tenant_id: Optional[uuid.UUID] = Query(default=None),
    admin: AuthenticatedUser = Depends(require_platform_admin),
) -> list[ApiKeyResponse]:
    filters = []
    if tenant_id:
        filters.append(ApiKey.tenant_id == tenant_id)

    async with open_rls_session(role="platform_admin") as session:
        rows = (
            await session.execute(
                select(ApiKey, Tenant.name)
                .join(Tenant, Tenant.id == ApiKey.tenant_id)
                .where(*filters)
                .order_by(desc(ApiKey.created_at))
            )
        ).all()

        await record_admin_audit(
            session,
            admin=admin,
            action="inspect_api_keys",
            resource_type="api_key",
            target_tenant_id=tenant_id,
            request=request,
        )

        return [
            ApiKeyResponse(
                id=k.id,
                tenant_id=k.tenant_id,
                tenant_name=t_name,
                name=k.name,
                key_prefix=k.key_prefix,
                is_revoked=k.is_revoked,
                revoked_at=k.revoked_at,
                last_used_at=k.last_used_at,
                created_at=k.created_at,
            )
            for k, t_name in rows
        ]


@router.post(
    "/api-keys/{tenant_id}",
    response_model=ApiKeyCreatedResponse,
    status_code=status.HTTP_201_CREATED,
)
async def admin_create_tenant_api_key(
    tenant_id: uuid.UUID,
    request: Request,
    payload: ApiKeyCreateRequest,
    admin: AuthenticatedUser = Depends(require_platform_admin),
) -> ApiKeyCreatedResponse:
    raw_secret, key_prefix, key_hash = generate_api_key_secret()
    async with open_rls_session(role="platform_admin") as session:
        tenant = (
            await session.execute(select(Tenant).where(Tenant.id == tenant_id))
        ).scalar_one_or_none()
        if not tenant:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Tenant not found")

        api_key = ApiKey(
            tenant_id=tenant.id,
            name=payload.name.strip(),
            key_prefix=key_prefix,
            key_hash=key_hash,
            created_by_user_id=admin.id,
        )
        session.add(api_key)
        await session.flush()

        await record_admin_audit(
            session,
            admin=admin,
            action="admin_create_api_key",
            resource_type="api_key",
            resource_id=str(api_key.id),
            target_tenant_id=tenant.id,
            details={"key_prefix": key_prefix, "name": api_key.name},
            request=request,
        )

        return ApiKeyCreatedResponse(
            id=api_key.id,
            tenant_id=api_key.tenant_id,
            tenant_name=tenant.name,
            name=api_key.name,
            key_prefix=api_key.key_prefix,
            is_revoked=api_key.is_revoked,
            revoked_at=api_key.revoked_at,
            last_used_at=api_key.last_used_at,
            created_at=api_key.created_at,
            raw_key=raw_secret,
        )


@router.post("/api-keys/{key_id}/revoke", response_model=ApiKeyResponse)
async def admin_revoke_api_key(
    key_id: uuid.UUID,
    request: Request,
    payload: ApiKeyRevokeRequest,
    admin: AuthenticatedUser = Depends(require_platform_admin),
) -> ApiKeyResponse:
    async with open_rls_session(role="platform_admin") as session:
        row = (
            await session.execute(
                select(ApiKey, Tenant.name)
                .join(Tenant, Tenant.id == ApiKey.tenant_id)
                .where(ApiKey.id == key_id)
            )
        ).first()
        if not row:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="API key not found")
        api_key, tenant_name = row
        if api_key.is_revoked:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST, detail="API key is already revoked"
            )
        if payload.confirm_prefix.strip() != api_key.key_prefix:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Safeguard check failed: confirm_prefix does not match key prefix",
            )

        api_key.is_revoked = True
        api_key.revoked_at = datetime.now(timezone.utc)
        api_key.revoked_by_user_id = admin.id
        await session.flush()

        await record_admin_audit(
            session,
            admin=admin,
            action="admin_revoke_api_key",
            resource_type="api_key",
            resource_id=str(api_key.id),
            target_tenant_id=api_key.tenant_id,
            details={"key_prefix": api_key.key_prefix},
            request=request,
        )

        return ApiKeyResponse(
            id=api_key.id,
            tenant_id=api_key.tenant_id,
            tenant_name=tenant_name,
            name=api_key.name,
            key_prefix=api_key.key_prefix,
            is_revoked=api_key.is_revoked,
            revoked_at=api_key.revoked_at,
            last_used_at=api_key.last_used_at,
            created_at=api_key.created_at,
        )


@router.get("/users")
async def list_platform_users(
    request: Request,
    admin: AuthenticatedUser = Depends(require_platform_admin),
) -> list[dict]:
    async with open_rls_session(role="platform_admin") as session:
        rows = (
            await session.execute(
                select(User, Tenant.name)
                .outerjoin(Tenant, Tenant.id == User.tenant_id)
                .order_by(User.role, User.email)
            )
        ).all()

        await record_admin_audit(
            session,
            admin=admin,
            action="list_users",
            resource_type="user",
            request=request,
        )

        return [
            {
                "id": str(u.id),
                "email": u.email,
                "full_name": u.full_name,
                "role": u.role,
                "tenant_id": str(u.tenant_id) if u.tenant_id else None,
                "tenant_name": t_name,
                "is_active": u.is_active,
                "created_at": u.created_at.isoformat(),
            }
            for u, t_name in rows
        ]


@router.get("/audit-logs")
async def get_audit_logs(
    limit: int = Query(default=50, ge=1, le=200),
    admin: AuthenticatedUser = Depends(require_platform_admin),
) -> list[dict]:
    async with open_rls_session(role="platform_admin") as session:
        rows = (
            await session.execute(
                select(AdminAuditLog).order_by(desc(AdminAuditLog.created_at)).limit(limit)
            )
        ).scalars().all()
        return [
            {
                "id": str(a.id),
                "admin_email": a.admin_email,
                "action": a.action,
                "resource_type": a.resource_type,
                "resource_id": a.resource_id,
                "target_tenant_id": str(a.target_tenant_id) if a.target_tenant_id else None,
                "details": a.details,
                "ip_address": a.ip_address,
                "created_at": a.created_at.isoformat(),
            }
            for a in rows
        ]
