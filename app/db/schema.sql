CREATE TABLE IF NOT EXISTS users (
    id uuid PRIMARY KEY,
    email text NOT NULL UNIQUE,
    password_hash text NOT NULL,
    full_name text NOT NULL,
    institution text,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS auth_sessions (
    id uuid PRIMARY KEY,
    user_id uuid NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    access_token_hash bytea NOT NULL UNIQUE,
    refresh_token_hash bytea NOT NULL UNIQUE,
    csrf_token text NOT NULL,
    user_agent text,
    created_at timestamptz NOT NULL DEFAULT now(),
    last_active_at timestamptz NOT NULL DEFAULT now(),
    access_expires_at timestamptz NOT NULL,
    refresh_expires_at timestamptz NOT NULL,
    CHECK (access_expires_at <= refresh_expires_at)
);

CREATE TABLE IF NOT EXISTS runs (
    run_id text PRIMARY KEY,
    user_id uuid NOT NULL REFERENCES users(id),
    run_name text NOT NULL,
    status text NOT NULL DEFAULT 'queued' CHECK (status IN ('queued', 'running', 'clustering', 'analysing', 'done', 'failed', 'cancelling', 'cancelled')),
    stream boolean NOT NULL,
    preset text NOT NULL,
    run_settings jsonb NOT NULL,
    clustering jsonb NOT NULL,
    error_phase text CHECK (error_phase IN ('runner', 'clustering', 'internal')),
    error_message text,
    streams_expired boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    search_started_at timestamptz,
    clustering_started_at timestamptz,
    analysis_started_at timestamptz,
    run_ended_at timestamptz,
    CHECK ((status = 'failed') = (error_phase IS NOT NULL))
);

CREATE TABLE IF NOT EXISTS results (
    run_id text PRIMARY KEY REFERENCES runs (run_id) ON DELETE CASCADE,
    body bytea NOT NULL
);

CREATE TABLE IF NOT EXISTS run_log_chunks (
    run_id text NOT NULL REFERENCES runs (run_id) ON DELETE CASCADE,
    chunk_number bigint NOT NULL,
    last_stream_id text NOT NULL,
    body bytea NOT NULL,
    PRIMARY KEY (run_id, chunk_number)
);

CREATE INDEX IF NOT EXISTS auth_sessions_expiry_idx ON auth_sessions (refresh_expires_at);
CREATE INDEX IF NOT EXISTS runs_owner_history_idx ON runs (user_id, created_at DESC, run_id DESC);
