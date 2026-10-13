-- Forward cancellation should scan only the affected workflow, not the queue.
CREATE INDEX conveyor_jobs_workflow ON conveyor_jobs(workflow_id,id)
    WHERE workflow_id IS NOT NULL;
