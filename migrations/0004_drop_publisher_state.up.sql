-- The Kafka event publisher is gone; SSE reads events straight from Postgres
-- and is woken by LISTEN/NOTIFY, so nothing tracks a publish watermark.
DROP TABLE IF EXISTS publisher_state;
