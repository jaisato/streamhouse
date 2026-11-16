ALTER TABLE export_jobs ADD COLUMN heartbeat_at TIMESTAMP WITH TIME ZONE;

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'streamhouse_app') THEN
        REVOKE UPDATE, DELETE, TRUNCATE ON audit_log FROM streamhouse_app;
        REVOKE INSERT, UPDATE, DELETE ON alembic_version FROM streamhouse_app;
    END IF;
END;
$$;
