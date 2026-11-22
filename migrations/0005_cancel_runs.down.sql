-- Postgres cannot drop a value from an enum, so both types are rebuilt without
-- it. Cancelled rows become the nearest older state: a cancelled task is dead
-- and a cancelled run failed. The partial indexes compare status with a
-- constant of the old type, so they are dropped and recreated around the swap.
UPDATE tasks SET status = 'dead' WHERE status = 'cancelled';
UPDATE runs SET status = 'failed' WHERE status = 'cancelled';

DROP INDEX IF EXISTS tasks_lease_expires_at_idx;
DROP INDEX IF EXISTS tasks_updated_at_idx;

ALTER TYPE task_status RENAME TO task_status_old;
CREATE TYPE task_status AS ENUM ('pending','running','blocked','completed','dead');
ALTER TABLE tasks
  ALTER COLUMN status DROP DEFAULT,
  ALTER COLUMN status TYPE task_status USING status::text::task_status,
  ALTER COLUMN status SET DEFAULT 'pending';
DROP TYPE task_status_old;

ALTER TYPE run_status RENAME TO run_status_old;
CREATE TYPE run_status AS ENUM ('active','completed','failed');
ALTER TABLE runs
  ALTER COLUMN status DROP DEFAULT,
  ALTER COLUMN status TYPE run_status USING status::text::run_status,
  ALTER COLUMN status SET DEFAULT 'active';
DROP TYPE run_status_old;

CREATE INDEX tasks_lease_expires_at_idx ON tasks (lease_expires_at) WHERE status = 'running';
CREATE INDEX tasks_updated_at_idx ON tasks (updated_at) WHERE status = 'pending';
