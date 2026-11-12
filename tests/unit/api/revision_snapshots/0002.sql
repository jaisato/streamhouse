CREATE INDEX audit_log_actor_key_id_idx ON audit_log (actor_key_id);

CREATE INDEX audit_log_holder_idx ON audit_log (holder);

CREATE INDEX audit_log_grant_id_action_idx ON audit_log (grant_id, action);

CREATE TABLE grants (
    id UUID NOT NULL,
    holder TEXT NOT NULL,
    grantee TEXT NOT NULL,
    scope JSONB NOT NULL,
    purpose TEXT NOT NULL,
    data_since DATE,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    expires_at TIMESTAMP WITH TIME ZONE NOT NULL,
    revoked_at TIMESTAMP WITH TIME ZONE,
    PRIMARY KEY (id),
    CONSTRAINT grants_purpose_check CHECK (length(purpose) BETWEEN 10 AND 500)
);

CREATE INDEX grants_holder_idx ON grants (holder);

CREATE INDEX grants_grantee_idx ON grants (grantee);

CREATE TABLE export_jobs (
    id UUID NOT NULL,
    holder TEXT NOT NULL,
    requested_by TEXT NOT NULL,
    format TEXT NOT NULL,
    record_types JSONB NOT NULL,
    status TEXT NOT NULL,
    attempts INTEGER NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    started_at TIMESTAMP WITH TIME ZONE,
    finished_at TIMESTAMP WITH TIME ZONE,
    expires_at TIMESTAMP WITH TIME ZONE,
    object_prefix TEXT,
    manifest JSONB,
    error TEXT,
    files_deleted_at TIMESTAMP WITH TIME ZONE,
    PRIMARY KEY (id),
    CONSTRAINT export_jobs_format_check CHECK (format IN ('parquet', 'csv')),
    CONSTRAINT export_jobs_status_check CHECK (status IN ('pending', 'running', 'succeeded', 'failed', 'expired'))
);

CREATE INDEX export_jobs_holder_idx ON export_jobs (holder);

CREATE INDEX export_jobs_pending_idx ON export_jobs (created_at) WHERE status = 'pending';

ALTER TABLE grants ADD CONSTRAINT grants_expires_at_check
CHECK (expires_at > created_at AND expires_at <= created_at + interval '2160 hours');
