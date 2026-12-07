-- Grants for non-superuser application role
GRANT USAGE ON SCHEMA public TO meterflow_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO meterflow_app;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO meterflow_app;

-- 1. tenants RLS
ALTER TABLE tenants ENABLE ROW LEVEL SECURITY;
ALTER TABLE tenants FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenants_select_policy ON tenants;
DROP POLICY IF EXISTS tenants_insert_policy ON tenants;
DROP POLICY IF EXISTS tenants_update_policy ON tenants;
DROP POLICY IF EXISTS tenants_delete_policy ON tenants;
CREATE POLICY tenants_select_policy ON tenants
    FOR SELECT
    USING (
        current_setting('app.current_role', true) IN ('platform_admin', 'auth_lookup', 'ingest_auth')
        OR (
            current_setting('app.current_role', true) IN ('tenant_user', 'ingest_worker')
            AND id::text = NULLIF(current_setting('app.current_tenant_id', true), '')
        )
    );
CREATE POLICY tenants_insert_policy ON tenants
    FOR INSERT
    WITH CHECK (current_setting('app.current_role', true) = 'platform_admin');
CREATE POLICY tenants_update_policy ON tenants
    FOR UPDATE
    USING (current_setting('app.current_role', true) = 'platform_admin')
    WITH CHECK (current_setting('app.current_role', true) = 'platform_admin');
CREATE POLICY tenants_delete_policy ON tenants
    FOR DELETE
    USING (current_setting('app.current_role', true) = 'platform_admin');

-- 2. users RLS
ALTER TABLE users ENABLE ROW LEVEL SECURITY;
ALTER TABLE users FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS users_select_policy ON users;
DROP POLICY IF EXISTS users_insert_policy ON users;
DROP POLICY IF EXISTS users_update_policy ON users;
CREATE POLICY users_select_policy ON users
    FOR SELECT
    USING (
        current_setting('app.current_role', true) IN ('platform_admin', 'auth_lookup')
        OR (
            current_setting('app.current_role', true) = 'tenant_user'
            AND tenant_id::text = NULLIF(current_setting('app.current_tenant_id', true), '')
        )
    );
CREATE POLICY users_insert_policy ON users
    FOR INSERT
    WITH CHECK (current_setting('app.current_role', true) = 'platform_admin');
CREATE POLICY users_update_policy ON users
    FOR UPDATE
    USING (current_setting('app.current_role', true) = 'platform_admin')
    WITH CHECK (current_setting('app.current_role', true) = 'platform_admin');

-- 3. usage_events RLS (partitioned parent table enforces RLS across all partitions)
ALTER TABLE usage_events ENABLE ROW LEVEL SECURITY;
ALTER TABLE usage_events FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS usage_events_isolation_policy ON usage_events;
CREATE POLICY usage_events_isolation_policy ON usage_events
    USING (
        current_setting('app.current_role', true) = 'platform_admin'
        OR (
            current_setting('app.current_role', true) IN ('tenant_user', 'ingest_worker')
            AND tenant_id::text = NULLIF(current_setting('app.current_tenant_id', true), '')
        )
    )
    WITH CHECK (
        current_setting('app.current_role', true) = 'platform_admin'
        OR (
            current_setting('app.current_role', true) IN ('tenant_user', 'ingest_worker')
            AND tenant_id::text = NULLIF(current_setting('app.current_tenant_id', true), '')
        )
    );

-- 4. usage_hourly_rollups RLS
ALTER TABLE usage_hourly_rollups ENABLE ROW LEVEL SECURITY;
ALTER TABLE usage_hourly_rollups FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS usage_hourly_rollups_isolation_policy ON usage_hourly_rollups;
CREATE POLICY usage_hourly_rollups_isolation_policy ON usage_hourly_rollups
    USING (
        current_setting('app.current_role', true) = 'platform_admin'
        OR (
            current_setting('app.current_role', true) IN ('tenant_user', 'ingest_worker')
            AND tenant_id::text = NULLIF(current_setting('app.current_tenant_id', true), '')
        )
    )
    WITH CHECK (
        current_setting('app.current_role', true) = 'platform_admin'
        OR (
            current_setting('app.current_role', true) IN ('tenant_user', 'ingest_worker')
            AND tenant_id::text = NULLIF(current_setting('app.current_tenant_id', true), '')
        )
    );

-- 4b. usage_daily_rollups RLS
ALTER TABLE usage_daily_rollups ENABLE ROW LEVEL SECURITY;
ALTER TABLE usage_daily_rollups FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS usage_daily_rollups_isolation_policy ON usage_daily_rollups;
CREATE POLICY usage_daily_rollups_isolation_policy ON usage_daily_rollups
    USING (
        current_setting('app.current_role', true) = 'platform_admin'
        OR (
            current_setting('app.current_role', true) IN ('tenant_user', 'ingest_worker')
            AND tenant_id::text = NULLIF(current_setting('app.current_tenant_id', true), '')
        )
    )
    WITH CHECK (
        current_setting('app.current_role', true) = 'platform_admin'
        OR (
            current_setting('app.current_role', true) IN ('tenant_user', 'ingest_worker')
            AND tenant_id::text = NULLIF(current_setting('app.current_tenant_id', true), '')
        )
    );

-- 5. ingestion_stage_rollups RLS
ALTER TABLE ingestion_stage_rollups ENABLE ROW LEVEL SECURITY;
ALTER TABLE ingestion_stage_rollups FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS ingestion_stage_rollups_isolation_policy ON ingestion_stage_rollups;
CREATE POLICY ingestion_stage_rollups_isolation_policy ON ingestion_stage_rollups
    USING (
        current_setting('app.current_role', true) = 'platform_admin'
        OR (
            current_setting('app.current_role', true) IN ('tenant_user', 'ingest_worker')
            AND tenant_id::text = NULLIF(current_setting('app.current_tenant_id', true), '')
        )
    )
    WITH CHECK (
        current_setting('app.current_role', true) = 'platform_admin'
        OR (
            current_setting('app.current_role', true) IN ('tenant_user', 'ingest_worker')
            AND tenant_id::text = NULLIF(current_setting('app.current_tenant_id', true), '')
        )
    );

-- 6. ingestion_records RLS
ALTER TABLE ingestion_records ENABLE ROW LEVEL SECURITY;
ALTER TABLE ingestion_records FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS ingestion_records_isolation_policy ON ingestion_records;
CREATE POLICY ingestion_records_isolation_policy ON ingestion_records
    USING (
        current_setting('app.current_role', true) = 'platform_admin'
        OR (
            current_setting('app.current_role', true) IN ('tenant_user', 'ingest_worker')
            AND tenant_id::text = NULLIF(current_setting('app.current_tenant_id', true), '')
        )
    )
    WITH CHECK (
        current_setting('app.current_role', true) = 'platform_admin'
        OR (
            current_setting('app.current_role', true) IN ('tenant_user', 'ingest_worker')
            AND tenant_id::text = NULLIF(current_setting('app.current_tenant_id', true), '')
        )
    );

-- 7. dlq_events RLS
ALTER TABLE dlq_events ENABLE ROW LEVEL SECURITY;
ALTER TABLE dlq_events FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS dlq_events_isolation_policy ON dlq_events;
CREATE POLICY dlq_events_isolation_policy ON dlq_events
    USING (
        current_setting('app.current_role', true) = 'platform_admin'
        OR (
            current_setting('app.current_role', true) IN ('tenant_user', 'ingest_worker')
            AND tenant_id::text = NULLIF(current_setting('app.current_tenant_id', true), '')
        )
    )
    WITH CHECK (
        current_setting('app.current_role', true) = 'platform_admin'
        OR (
            current_setting('app.current_role', true) IN ('tenant_user', 'ingest_worker')
            AND tenant_id::text = NULLIF(current_setting('app.current_tenant_id', true), '')
        )
    );

-- 8. api_keys RLS
ALTER TABLE api_keys ENABLE ROW LEVEL SECURITY;
ALTER TABLE api_keys FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS api_keys_isolation_policy ON api_keys;
DROP POLICY IF EXISTS api_keys_select_policy ON api_keys;
DROP POLICY IF EXISTS api_keys_insert_policy ON api_keys;
DROP POLICY IF EXISTS api_keys_update_policy ON api_keys;
DROP POLICY IF EXISTS api_keys_delete_policy ON api_keys;

CREATE POLICY api_keys_select_policy ON api_keys
    FOR SELECT
    USING (
        current_setting('app.current_role', true) IN ('platform_admin', 'ingest_auth')
        OR (
            current_setting('app.current_role', true) IN ('tenant_user', 'ingest_worker')
            AND tenant_id::text = NULLIF(current_setting('app.current_tenant_id', true), '')
        )
    );
CREATE POLICY api_keys_insert_policy ON api_keys
    FOR INSERT
    WITH CHECK (
        current_setting('app.current_role', true) = 'platform_admin'
        OR (
            current_setting('app.current_role', true) = 'tenant_user'
            AND tenant_id::text = NULLIF(current_setting('app.current_tenant_id', true), '')
        )
    );
CREATE POLICY api_keys_update_policy ON api_keys
    FOR UPDATE
    USING (
        current_setting('app.current_role', true) = 'platform_admin'
        OR (
            current_setting('app.current_role', true) IN ('tenant_user', 'ingest_worker')
            AND tenant_id::text = NULLIF(current_setting('app.current_tenant_id', true), '')
        )
    )
    WITH CHECK (
        current_setting('app.current_role', true) = 'platform_admin'
        OR (
            current_setting('app.current_role', true) IN ('tenant_user', 'ingest_worker')
            AND tenant_id::text = NULLIF(current_setting('app.current_tenant_id', true), '')
        )
    );
CREATE POLICY api_keys_delete_policy ON api_keys
    FOR DELETE
    USING (
        current_setting('app.current_role', true) = 'platform_admin'
        OR (
            current_setting('app.current_role', true) = 'tenant_user'
            AND tenant_id::text = NULLIF(current_setting('app.current_tenant_id', true), '')
        )
    );

-- 9. admin_audit_logs RLS (strictly platform_admin only)
ALTER TABLE admin_audit_logs ENABLE ROW LEVEL SECURITY;
ALTER TABLE admin_audit_logs FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS admin_audit_logs_policy ON admin_audit_logs;
CREATE POLICY admin_audit_logs_policy ON admin_audit_logs
    USING (current_setting('app.current_role', true) = 'platform_admin')
    WITH CHECK (current_setting('app.current_role', true) = 'platform_admin');
