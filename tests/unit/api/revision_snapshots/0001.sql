CREATE TABLE api_keys (
    id UUID NOT NULL,
    key_id CHAR(16) NOT NULL,
    secret_hash BYTEA NOT NULL,
    role TEXT NOT NULL,
    subject TEXT,
    label TEXT NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    expires_at TIMESTAMP WITH TIME ZONE,
    revoked_at TIMESTAMP WITH TIME ZONE,
    PRIMARY KEY (id),
    CONSTRAINT api_keys_key_id_key UNIQUE (key_id),
    CONSTRAINT api_keys_role_check CHECK (role IN ('holder', 'third_party', 'operator')),
    CONSTRAINT api_keys_subject_check CHECK ((role = 'operator' AND subject IS NULL) OR (role <> 'operator' AND subject IS NOT NULL))
);

CREATE TABLE audit_log (
    id BIGINT GENERATED ALWAYS AS IDENTITY,
    occurred_at TIMESTAMP WITH TIME ZONE NOT NULL,
    request_id TEXT,
    actor_key_id TEXT,
    actor_role TEXT,
    action TEXT NOT NULL,
    holder TEXT,
    grant_id UUID,
    outcome TEXT NOT NULL,
    details JSONB NOT NULL,
    prev_hash BYTEA NOT NULL,
    row_hash BYTEA NOT NULL,
    PRIMARY KEY (id),
    CONSTRAINT audit_log_prev_hash_key UNIQUE (prev_hash),
    CONSTRAINT audit_log_row_hash_key UNIQUE (row_hash),
    CONSTRAINT audit_log_outcome_check CHECK (outcome IN ('allowed', 'denied', 'error'))
);

CREATE FUNCTION audit_log_append_only() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'audit_log is append-only';
END;
$$;

CREATE TRIGGER audit_log_append_only BEFORE UPDATE OR DELETE ON audit_log
FOR EACH ROW EXECUTE FUNCTION audit_log_append_only();

CREATE TRIGGER audit_log_append_only_truncate BEFORE TRUNCATE ON audit_log
FOR EACH STATEMENT EXECUTE FUNCTION audit_log_append_only();
