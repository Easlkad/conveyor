ALTER TABLE conveyor_workflows ADD COLUMN last_checked_at timestamptz NOT NULL DEFAULT now();
DROP INDEX conveyor_workflows_active;
CREATE INDEX conveyor_workflows_active ON conveyor_workflows(last_checked_at,id)
    WHERE state IN ('running','compensating');
