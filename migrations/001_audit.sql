CREATE TABLE IF NOT EXISTS rate_limit_audit (
    id BIGSERIAL PRIMARY KEY,
    observed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    request_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    route TEXT NOT NULL,
    method TEXT NOT NULL,
    algorithm TEXT NOT NULL,
    allowed BOOLEAN NOT NULL,
    cost BIGINT NOT NULL,
    quota_limit BIGINT NOT NULL,
    remaining BIGINT NOT NULL,
    retry_after_ms BIGINT NOT NULL,
    reason TEXT NOT NULL,
    source TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_rate_limit_audit_tenant_time
    ON rate_limit_audit (tenant_id, observed_at DESC);

CREATE INDEX IF NOT EXISTS idx_rate_limit_audit_request_id
    ON rate_limit_audit (request_id);
