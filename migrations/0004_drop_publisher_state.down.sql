CREATE TABLE publisher_state (
  id             INT PRIMARY KEY DEFAULT 1,
  last_event_id  BIGINT NOT NULL DEFAULT 0,
  CHECK (id = 1)
);
INSERT INTO publisher_state (id, last_event_id) VALUES (1, 0);
