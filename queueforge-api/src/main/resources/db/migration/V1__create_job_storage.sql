CREATE TABLE jobs (
    id uuid PRIMARY KEY,
    type varchar(32) NOT NULL CHECK (type IN ('TEXT_STATS', 'DEMO_DELAY', 'CSV_SUMMARY', 'DEMO_FAIL')),
    status varchar(24) NOT NULL DEFAULT 'QUEUED'
        CHECK (status IN ('QUEUED', 'RUNNING', 'RETRY_SCHEDULED', 'SUCCEEDED', 'FAILED', 'CANCELLED')),
    payload jsonb NOT NULL CHECK (jsonb_typeof(payload) = 'object' AND octet_length(payload::text) <= 524288),
    result jsonb,
    attempt_count integer NOT NULL DEFAULT 0 CHECK (attempt_count BETWEEN 0 AND max_attempts),
    max_attempts integer NOT NULL DEFAULT 3 CHECK (max_attempts BETWEEN 1 AND 10),
    next_run_at timestamptz,
    worker_id varchar(128),
    lease_until timestamptz,
    execution_token uuid,
    idempotency_key varchar(128) UNIQUE,
    request_hash varchar(64),
    parent_job_id uuid REFERENCES jobs(id),
    error_code varchar(64),
    error_message varchar(1024),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    started_at timestamptz,
    finished_at timestamptz,
    CHECK ((idempotency_key IS NULL) = (request_hash IS NULL))
);

CREATE INDEX jobs_created_idx ON jobs (created_at DESC, id DESC);
CREATE INDEX jobs_status_created_idx ON jobs (status, created_at DESC, id DESC);
CREATE INDEX jobs_retry_idx ON jobs (next_run_at) WHERE status = 'RETRY_SCHEDULED';
CREATE INDEX jobs_lease_idx ON jobs (lease_until) WHERE status = 'RUNNING';

CREATE TABLE job_attempts (
    id uuid PRIMARY KEY,
    job_id uuid NOT NULL REFERENCES jobs(id),
    attempt_number integer NOT NULL CHECK (attempt_number > 0),
    execution_token uuid NOT NULL UNIQUE,
    worker_id varchar(128) NOT NULL,
    status varchar(24) NOT NULL CHECK (status IN ('RUNNING', 'SUCCEEDED', 'FAILED', 'TIMED_OUT')),
    started_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz,
    error_code varchar(64),
    error_message varchar(1024),
    UNIQUE (job_id, attempt_number)
);

CREATE TABLE outbox_events (
    id uuid PRIMARY KEY,
    job_id uuid NOT NULL REFERENCES jobs(id),
    event_type varchar(32) NOT NULL CHECK (event_type IN ('JOB_EXECUTE', 'JOB_FAILED')),
    payload jsonb NOT NULL CHECK (jsonb_typeof(payload) = 'object' AND octet_length(payload::text) <= 4096),
    status varchar(16) NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'CLAIMED', 'PUBLISHED')),
    available_at timestamptz NOT NULL DEFAULT now(),
    publish_attempts integer NOT NULL DEFAULT 0 CHECK (publish_attempts >= 0),
    lease_until timestamptz,
    claim_token uuid,
    last_error varchar(1024),
    created_at timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz
);

CREATE INDEX outbox_job_idx ON outbox_events (job_id);
CREATE INDEX outbox_pending_idx ON outbox_events (available_at, id) WHERE status = 'PENDING';
CREATE INDEX outbox_lease_idx ON outbox_events (lease_until) WHERE status = 'CLAIMED';
