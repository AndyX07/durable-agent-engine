-- Reverse of 0001_init.up.sql. Tables drop in reverse dependency order; their
-- indexes go with them.

DROP TABLE IF EXISTS publisher_state;
DROP TABLE IF EXISTS workers;
DROP TABLE IF EXISTS tool_calls;
DROP TABLE IF EXISTS task_events;
DROP TABLE IF EXISTS events;
DROP TABLE IF EXISTS outbox;
DROP TABLE IF EXISTS tasks;
DROP TABLE IF EXISTS runs;

DROP TYPE IF EXISTS task_status;
DROP TYPE IF EXISTS run_status;
