export type UserRole = "platform_admin" | "tenant_user";

export interface UserProfile {
  id: string;
  email: string;
  full_name: string;
  role: UserRole;
  tenant_id: string | null;
  tenant_name: string | null;
  tenant_slug: string | null;
  tenant_plan: string | null;
  tenant_status: string | null;
  monthly_quota_events: number | null;
}

export interface LoginResponse {
  access_token: string;
  token_type: string;
  user: UserProfile;
}

export interface UnitAggregation {
  unit: string;
  event_type: string;
  event_count: number;
  total_quantity: number;
}

export interface TimeSeriesPoint {
  bucket: string;
  event_count: number;
  total_quantity: number;
  unit?: string | null;
}

export interface UsageEvent {
  id: string;
  tenant_id: string;
  tenant_name?: string | null;
  event_id: string;
  event_type: string;
  quantity: number;
  unit: string;
  attributes: Record<string, unknown>;
  occurred_at: string;
  ingested_at: string;
  persisted_at: string;
}

export interface PaginatedEvents {
  items: UsageEvent[];
  total: number;
  page: number;
  page_size: number;
}

export interface IngestionRecord {
  id: string;
  tenant_id: string;
  event_id: string;
  event_type: string;
  status: "accepted_by_api" | "acked_by_kafka" | "persisted" | "failed" | "dead_lettered";
  source: string;
  kafka_topic?: string | null;
  kafka_partition?: number | null;
  kafka_offset?: number | null;
  error_message?: string | null;
  accepted_at: string;
  kafka_acked_at?: string | null;
  persisted_at?: string | null;
  failed_at?: string | null;
}

export interface IngestionStageCounts {
  accepted_by_api: number;
  acked_by_kafka: number;
  persisted: number;
  failed: number;
  dead_lettered: number;
}

export interface TenantOverview {
  tenant_id: string;
  tenant_name: string;
  tenant_slug: string;
  plan: string;
  status: string;
  monthly_quota_events: number;
  current_period_events: number;
  total_events: number;
  recent_failures_count: number;
  active_api_keys_count: number;
  usage_by_event_type: UnitAggregation[];
  usage_trends: TimeSeriesPoint[];
  recent_events: UsageEvent[];
  recent_failures: IngestionRecord[];
  ingestion_activity: IngestionStageCounts;
}

export interface TenantAnalytics {
  aggregations_by_unit: UnitAggregation[];
  time_series: TimeSeriesPoint[];
  available_event_types: string[];
  total_events: number;
}

export interface TenantIngestionActivity {
  stage_counts: IngestionStageCounts;
  records: IngestionRecord[];
  total: number;
  page: number;
  page_size: number;
}

export interface ApiKeyItem {
  id: string;
  tenant_id: string;
  tenant_name?: string | null;
  name: string;
  key_prefix: string;
  is_revoked: boolean;
  revoked_at?: string | null;
  last_used_at?: string | null;
  created_at: string;
}

export interface ApiKeyCreated extends ApiKeyItem {
  raw_key: string;
}

export interface TenantAccount {
  tenant_id: string;
  tenant_name: string;
  tenant_slug: string;
  plan: string;
  status: string;
  monthly_quota_events: number;
  current_period_events: number;
  created_at: string;
  user_email: string;
  user_full_name: string;
  user_role: string;
}

export interface TenantSummary {
  id: string;
  name: string;
  slug: string;
  plan: string;
  status: string;
  monthly_quota_events: number;
  total_events: number;
  current_period_events: number;
  active_api_keys: number;
  user_count: number;
  created_at: string;
}

export interface AdminOverview {
  total_tenants: number;
  active_tenants: number;
  total_persisted_events: number;
  ingestion_throughput_eps: number;
  kafka_consumer_lag: number;
  consumer_health_status: string;
  database_size_bytes: number;
  database_health_status: string;
  failed_events_count: number;
  dlq_events_count: number;
  events_over_time: TimeSeriesPoint[];
  event_type_distribution: UnitAggregation[];
  top_tenants_by_volume: Array<{
    tenant_id: string;
    name: string;
    slug: string;
    plan: string;
    event_count: number;
  }>;
  plan_distribution: Array<{ plan: string; count: number }>;
}

export interface AdminSystemHealth {
  database_health: string;
  database_size_bytes: number;
  database_size_pretty: string;
  active_connections: number;
  rls_tables: Array<{ table: string; rls_enabled: boolean; rls_forced: boolean }>;
  api_status: string;
  ingestion_stage_counts: IngestionStageCounts;
  recent_audit_logs: Array<{
    id: string;
    admin_email: string;
    action: string;
    resource_type: string;
    resource_id?: string | null;
    target_tenant_id?: string | null;
    details: Record<string, unknown>;
    ip_address?: string | null;
    created_at: string;
  }>;
}

export interface AdminKafkaStatus {
  kafka_enabled: boolean;
  broker_reachable: boolean;
  events_topic: string;
  dlq_topic: string;
  consumer_group: string;
  total_lag: number;
  partition_lags: Array<{
    topic: string;
    partition: number;
    end_offset: number;
    committed_offset: number;
    lag: number;
  }>;
  consumers: Array<{
    consumer_id: string;
    consumer_group: string;
    status: string;
    processed_count: number;
    failed_count: number;
    last_lag: number;
    last_heartbeat_at: string;
  }>;
  dlq_count: number;
  unresolved_dlq_count: number;
  recent_dlq_events: Array<{
    id: string;
    tenant_id: string;
    tenant_name: string;
    event_id: string;
    event_type: string;
    error_reason: string;
    retry_count: number;
    resolved: boolean;
    created_at: string;
  }>;
}

export interface PerformanceSimResult {
  run_id: string;
  target_tenant_id: string | null;
  events_requested: number;
  events_persisted: number;
  events_failed: number;
  duration_ms: number;
  throughput_eps: number;
  avg_latency_ms: number;
  p95_latency_ms: number;
  mode: string;
}
