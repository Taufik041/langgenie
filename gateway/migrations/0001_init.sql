CREATE TABLE workspaces (
    id            text PRIMARY KEY,
    name          text NOT NULL,
    plan          text NOT NULL DEFAULT 'starter' CHECK (plan IN ('starter', 'payg')),
    balance_micro bigint NOT NULL DEFAULT 0,
    created_at    timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE users (
    id            text PRIMARY KEY,
    workspace_id  text NOT NULL UNIQUE REFERENCES workspaces (id),
    name          text NOT NULL,
    email         text NOT NULL UNIQUE,
    password_hash text NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE sessions (
    token_hash bytea PRIMARY KEY,
    user_id    text NOT NULL REFERENCES users (id),
    created_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz NOT NULL
);
CREATE INDEX sessions_expires ON sessions (expires_at);

CREATE TABLE api_keys (
    id           text PRIMARY KEY,
    workspace_id text NOT NULL REFERENCES workspaces (id),
    name         text NOT NULL,
    prefix       text NOT NULL,
    hash         bytea NOT NULL UNIQUE,
    created_at   timestamptz NOT NULL DEFAULT now(),
    last_used_at timestamptz,
    revoked_at   timestamptz
);
CREATE INDEX api_keys_workspace ON api_keys (workspace_id, created_at DESC);

CREATE TABLE jobs (
    id               text PRIMARY KEY,
    workspace_id     text NOT NULL REFERENCES workspaces (id),
    key_id           text REFERENCES api_keys (id),
    source           text NOT NULL CHECK (source IN ('api', 'playground')),
    model            text NOT NULL,
    task             text NOT NULL CHECK (task IN ('transcribe', 'translate')),
    with_timestamps  boolean NOT NULL,
    batch            boolean NOT NULL,
    status           text NOT NULL DEFAULT 'queued' CHECK (status IN ('queued', 'running', 'done', 'failed')),
    audio_key        text NOT NULL,
    audio_bytes      bigint NOT NULL,
    audio_deleted_at timestamptz,
    idempotency_key  text,
    request_hash     bytea NOT NULL,
    duration_ms      bigint,
    transcript       text,
    segments         json, -- not jsonb, which would reorder the keys
    engine_model     text,
    engine_revision  text,
    error_code       text,
    error_message    text,
    created_at       timestamptz NOT NULL DEFAULT now(),
    started_at       timestamptz,
    finished_at      timestamptz,
    deadline_at      timestamptz NOT NULL,
    UNIQUE (workspace_id, idempotency_key)
);
CREATE INDEX jobs_workspace ON jobs (workspace_id, created_at DESC);
CREATE INDEX jobs_unfinished ON jobs (deadline_at) WHERE status IN ('queued', 'running');
CREATE INDEX jobs_audio_kept ON jobs (finished_at) WHERE audio_deleted_at IS NULL;

CREATE TABLE job_events (
    job_id  text NOT NULL REFERENCES jobs (id),
    seq     bigint NOT NULL,
    ts      timestamptz NOT NULL DEFAULT now(),
    key     text NOT NULL,
    type    text NOT NULL,
    payload json NOT NULL,
    PRIMARY KEY (job_id, seq),
    UNIQUE (job_id, key)
);

-- Written in the job's own transaction, deleted once the broker has confirmed the message.
CREATE TABLE outbox (
    id         bigserial PRIMARY KEY,
    job_id     text NOT NULL REFERENCES jobs (id),
    created_at timestamptz NOT NULL DEFAULT now()
);

-- workspaces.balance_micro is always the sum of a workspace's entries.
CREATE TABLE credit_ledger (
    id           bigserial PRIMARY KEY,
    workspace_id text NOT NULL REFERENCES workspaces (id),
    kind         text NOT NULL CHECK (kind IN ('signup', 'charge', 'admin')),
    amount_micro bigint NOT NULL,
    job_id       text UNIQUE REFERENCES jobs (id),
    created_at   timestamptz NOT NULL DEFAULT now(),
    CHECK ((kind = 'charge') = (job_id IS NOT NULL))
);
CREATE INDEX credit_ledger_workspace ON credit_ledger (workspace_id, id);
