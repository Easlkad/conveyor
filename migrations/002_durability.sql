ALTER TABLE conveyor_jobs ADD COLUMN lease_expires_at timestamptz;
ALTER TABLE conveyor_jobs ADD COLUMN unique_key text;
-- Recover running jobs left by the pre-lease release as soon as workers start.
UPDATE conveyor_jobs SET lease_expires_at=clock_timestamp() WHERE state='running';
ALTER TABLE conveyor_jobs ADD CONSTRAINT conveyor_jobs_unique UNIQUE (kind,queue,unique_key);
CREATE INDEX conveyor_jobs_lease ON conveyor_jobs (lease_expires_at,id) WHERE state='running';
CREATE INDEX conveyor_jobs_scheduled ON conveyor_jobs (run_at,id) WHERE state='scheduled';

CREATE FUNCTION conveyor_notify() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' OR NEW.state IS DISTINCT FROM OLD.state THEN
        IF NEW.state IN ('available','retryable','cancelled') THEN
            PERFORM pg_notify('conveyor_jobs_changed', '');
        END IF;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER conveyor_jobs_notify AFTER INSERT OR UPDATE ON conveyor_jobs
    FOR EACH ROW EXECUTE FUNCTION conveyor_notify();
