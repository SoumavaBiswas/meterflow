-- Create non-superuser application role so PostgreSQL Row-Level Security (RLS)
-- is strictly enforced on every application query.
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'meterflow_app') THEN
        CREATE ROLE meterflow_app WITH LOGIN PASSWORD 'dev_app_password_change_me'
            NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION;
    END IF;
END
$$;
