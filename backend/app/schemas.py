from datetime import datetime
from typing import Any, Literal, Optional
import uuid

from pydantic import BaseModel, Field, field_validator


# --- Auth ---
class LoginRequest(BaseModel):
    email: str = Field(..., min_length=3, max_length=255)
    password: str = Field(..., min_length=1, max_length=255)


class UserProfile(BaseModel):
    id: uuid.UUID
    email: str
    full_name: str
    role: Literal["platform_admin", "tenant_user"]
    tenant_id: Optional[uuid.UUID] = None
    tenant_name: Optional[str] = None
    tenant_slug: Optional[str] = None
    tenant_plan: Optional[str] = None
    tenant_status: Optional[str] = None
    monthly_quota_events: Optional[int] = None


class LoginResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"
    user: UserProfile


# --- Ingestion ---
class IngestEventItem(BaseModel):
    event_id: str = Field(..., min_length=1, max_length=128)
    event_type: str = Field(..., min_length=1, max_length=120)
    quantity: float = Field(..., ge=0)
    unit: str = Field(..., min_length=1, max_length=48)
    attributes: dict[str, Any] = Field(default_factory=dict)
    occurred_at: datetime
    # Optional field solely to detect & reject cross-tenant spoofing attempts
    tenant_id: Optional[str] = None


class IngestBatchRequest(BaseModel):
    events: list[IngestEventItem] = Field(..., min_length=1, max_length=500)
    tenant_id: Optional[str] = None


class IngestEventResult(BaseModel):
    event_id: str
    status: str
    kafka_topic: Optional[str] = None
    kafka_partition: Optional[int] = None
    kafka_offset: Optional[int] = None
    error: Optional[str] = None


class IngestBatchResponse(BaseModel):
    accepted: int
    acked_by_kafka: int
    persisted: int
    failed: int
    results: list[IngestEventResult]


# --- API Keys ---
class ApiKeyCreateRequest(BaseModel):
    name: str = Field(..., min_length=2, max_length=120)
    tenant_id: Optional[str] = None


class ApiKeyRevokeRequest(BaseModel):
    confirm_prefix: str = Field(..., min_length=4, max_length=24)
    tenant_id: Optional[str] = None


class ApiKeyResponse(BaseModel):
    id: uuid.UUID
    tenant_id: uuid.UUID
    tenant_name: Optional[str] = None
    name: str
    key_prefix: str
    is_revoked: bool
    revoked_at: Optional[datetime] = None
    last_used_at: Optional[datetime] = None
    created_at: datetime


class ApiKeyCreatedResponse(ApiKeyResponse):
    raw_key: str


# --- Usage & Events ---
class UsageEventOut(BaseModel):
    id: uuid.UUID
    tenant_id: uuid.UUID
    tenant_name: Optional[str] = None
    event_id: str
    event_type: str
    quantity: float
    unit: str
    attributes: dict[str, Any]
    occurred_at: datetime
    ingested_at: datetime
    persisted_at: datetime


class PaginatedEventsResponse(BaseModel):
    items: list[UsageEventOut]
    total: int
    page: int
    page_size: int


class UnitAggregation(BaseModel):
    unit: str
    event_type: str
    event_count: int
    total_quantity: float


class TimeSeriesPoint(BaseModel):
    bucket: str
    event_count: int
    total_quantity: float
    unit: Optional[str] = None


class IngestionRecordOut(BaseModel):
    id: uuid.UUID
    tenant_id: uuid.UUID
    event_id: str
    event_type: str
    status: str
    source: str
    kafka_topic: Optional[str] = None
    kafka_partition: Optional[int] = None
    kafka_offset: Optional[int] = None
    error_message: Optional[str] = None
    accepted_at: datetime
    kafka_acked_at: Optional[datetime] = None
    persisted_at: Optional[datetime] = None
    failed_at: Optional[datetime] = None


class IngestionStageCounts(BaseModel):
    accepted_by_api: int
    acked_by_kafka: int
    persisted: int
    failed: int
    dead_lettered: int


class TenantOverviewResponse(BaseModel):
    tenant_id: uuid.UUID
    tenant_name: str
    tenant_slug: str
    plan: str
    status: str
    monthly_quota_events: int
    current_period_events: int
    total_events: int
    recent_failures_count: int
    active_api_keys_count: int
    usage_by_event_type: list[UnitAggregation]
    usage_trends: list[TimeSeriesPoint]
    recent_events: list[UsageEventOut]
    recent_failures: list[IngestionRecordOut]
    ingestion_activity: IngestionStageCounts


class TenantAnalyticsResponse(BaseModel):
    aggregations_by_unit: list[UnitAggregation]
    time_series: list[TimeSeriesPoint]
    available_event_types: list[str]
    total_events: int


class TenantIngestionActivityResponse(BaseModel):
    stage_counts: IngestionStageCounts
    records: list[IngestionRecordOut]
    total: int
    page: int
    page_size: int


class TenantAccountResponse(BaseModel):
    tenant_id: uuid.UUID
    tenant_name: str
    tenant_slug: str
    plan: str
    status: str
    monthly_quota_events: int
    current_period_events: int
    created_at: datetime
    user_email: str
    user_full_name: str
    user_role: str


# --- Admin Schemas ---
class TenantCreateRequest(BaseModel):
    name: str = Field(..., min_length=2, max_length=120)
    slug: str = Field(..., min_length=2, max_length=64, pattern=r"^[a-z0-9-]+$")
    plan: Literal["free", "starter", "pro", "enterprise"] = "starter"
    monthly_quota_events: Optional[int] = Field(default=None, ge=100)


class TenantUpdateRequest(BaseModel):
    name: Optional[str] = Field(default=None, min_length=2, max_length=120)
    plan: Optional[Literal["free", "starter", "pro", "enterprise"]] = None
    status: Optional[Literal["active", "suspended", "archived"]] = None
    monthly_quota_events: Optional[int] = Field(default=None, ge=100)
    confirm_slug: Optional[str] = None

    @field_validator("confirm_slug")
    @classmethod
    def strip_confirm_slug(cls, v: Optional[str]) -> Optional[str]:
        return v.strip() if v else v


class TenantSummaryOut(BaseModel):
    id: uuid.UUID
    name: str
    slug: str
    plan: str
    status: str
    monthly_quota_events: int
    total_events: int
    current_period_events: int
    active_api_keys: int
    user_count: int
    created_at: datetime


class AdminOverviewResponse(BaseModel):
    total_tenants: int
    active_tenants: int
    total_persisted_events: int
    ingestion_throughput_eps: float
    kafka_consumer_lag: int
    consumer_health_status: str
    database_size_bytes: int
    database_health_status: str
    failed_events_count: int
    dlq_events_count: int
    events_over_time: list[TimeSeriesPoint]
    event_type_distribution: list[UnitAggregation]
    top_tenants_by_volume: list[dict[str, Any]]
    plan_distribution: list[dict[str, Any]]


class AdminKafkaStatusResponse(BaseModel):
    kafka_enabled: bool
    broker_reachable: bool
    events_topic: str
    dlq_topic: str
    consumer_group: str
    total_lag: int
    partition_lags: list[dict[str, Any]]
    consumers: list[dict[str, Any]]
    dlq_count: int
    unresolved_dlq_count: int
    recent_dlq_events: list[dict[str, Any]]


class AdminSystemHealthResponse(BaseModel):
    database_health: str
    database_size_bytes: int
    database_size_pretty: str
    active_connections: int
    rls_tables: list[dict[str, Any]]
    api_status: str
    ingestion_stage_counts: IngestionStageCounts
    recent_audit_logs: list[dict[str, Any]]


class PerformanceSimRequest(BaseModel):
    target_tenant_id: Optional[uuid.UUID] = None
    event_count: int = Field(default=100, ge=1, le=2000)
    batch_size: int = Field(default=25, ge=1, le=250)
    failure_rate: float = Field(default=0.0, ge=0.0, le=0.5)
    event_type: str = Field(default="perf.synthetic_event", min_length=2, max_length=80)


class PerformanceSimResponse(BaseModel):
    run_id: str
    target_tenant_id: Optional[uuid.UUID]
    events_requested: int
    events_persisted: int
    events_failed: int
    duration_ms: float
    throughput_eps: float
    avg_latency_ms: float
    p95_latency_ms: float
    mode: str
