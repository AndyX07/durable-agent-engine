ALTER TABLE task_events ADD COLUMN request_hash TEXT NOT NULL DEFAULT '';
ALTER TABLE task_events ALTER COLUMN request_hash DROP DEFAULT;
