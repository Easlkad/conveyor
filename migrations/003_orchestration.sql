CREATE TABLE conveyor_periodic_jobs (
    name text PRIMARY KEY CHECK (name <> ''),
    spec text NOT NULL,
    kind text NOT NULL,
    args jsonb NOT NULL,
    queue text NOT NULL,
    priority integer NOT NULL,
    max_attempts integer NOT NULL CHECK (max_attempts > 0),
    next_run_at timestamptz NOT NULL
);
CREATE INDEX conveyor_periodic_due ON conveyor_periodic_jobs(next_run_at);

CREATE TABLE conveyor_workflows (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name text NOT NULL CHECK (name <> ''),
    state text NOT NULL DEFAULT 'running' CHECK (state IN
        ('running','completed','compensating','compensated','compensation_failed')),
    error text,
    created_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz
);
CREATE INDEX conveyor_workflows_active ON conveyor_workflows(id)
    WHERE state IN ('running','compensating');

CREATE TABLE conveyor_workflow_steps (
    workflow_id bigint NOT NULL REFERENCES conveyor_workflows(id),
    name text NOT NULL,
    position integer NOT NULL,
    depends_on text[] NOT NULL,
    kind text NOT NULL,
    args jsonb NOT NULL,
    queue text NOT NULL,
    priority integer NOT NULL,
    max_attempts integer NOT NULL CHECK (max_attempts > 0),
    compensation_kind text,
    compensation_args jsonb,
    job_id bigint UNIQUE REFERENCES conveyor_jobs(id),
    compensation_job_id bigint UNIQUE REFERENCES conveyor_jobs(id),
    PRIMARY KEY (workflow_id,name),
    UNIQUE (workflow_id,position)
);
ALTER TABLE conveyor_jobs ADD COLUMN output jsonb;
ALTER TABLE conveyor_jobs ADD COLUMN workflow_id bigint REFERENCES conveyor_workflows(id);
ALTER TABLE conveyor_jobs ADD COLUMN step_name text;
ALTER TABLE conveyor_jobs ADD COLUMN compensation boolean NOT NULL DEFAULT false;
ALTER TABLE conveyor_jobs ADD CONSTRAINT conveyor_job_workflow_step
    FOREIGN KEY (workflow_id,step_name) REFERENCES conveyor_workflow_steps(workflow_id,name);
ALTER TABLE conveyor_jobs ADD CONSTRAINT conveyor_job_workflow_metadata CHECK (
    (workflow_id IS NULL AND step_name IS NULL AND NOT compensation) OR
    (workflow_id IS NOT NULL AND step_name IS NOT NULL)
);
