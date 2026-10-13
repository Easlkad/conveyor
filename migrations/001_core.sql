CREATE TABLE conveyor_jobs (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    kind text NOT NULL CHECK (kind <> ''),
    queue text NOT NULL CHECK (queue <> ''),
    args jsonb NOT NULL,
    state text NOT NULL DEFAULT 'available' CHECK (state IN
        ('scheduled','available','running','retryable','completed','cancelled','discarded')),
    priority integer NOT NULL DEFAULT 0,
    attempt integer NOT NULL DEFAULT 0 CHECK (attempt >= 0),
    max_attempts integer NOT NULL DEFAULT 25 CHECK (max_attempts > 0),
    run_at timestamptz NOT NULL DEFAULT now(),
    created_at timestamptz NOT NULL DEFAULT now(),
    started_at timestamptz,
    finished_at timestamptz,
    CHECK (attempt <= max_attempts)
);
CREATE INDEX conveyor_jobs_fetch ON conveyor_jobs (queue, priority, run_at, id)
    WHERE state IN ('available', 'retryable');
CREATE TABLE conveyor_job_errors (
    job_id bigint NOT NULL REFERENCES conveyor_jobs(id) ON DELETE CASCADE,
    attempt integer NOT NULL,
    error text NOT NULL,
    occurred_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (job_id, attempt)
);
