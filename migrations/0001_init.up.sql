-- Two states are deliberately absent:
--   * no 'failed' task status  — a failing worker moves the task straight to
--     'pending' (retry) or 'dead' (exhausted/permanent) in one statement, so there
--     is no intermediate row anyone can observe. run_status DOES have 'failed',
--     set when the root task goes dead.
--   * no 'dispatched' status   — an outbox row IS the record of "publish owed".
--     This removes a state and a race.
-- Terminal is exactly ('completed','dead'); the DLX routing decision and orphan
-- reaper both key on that pair.

CREATE TYPE run_status  AS ENUM ('active','completed','failed');
CREATE TYPE task_status AS ENUM ('pending','running','blocked','completed','dead');

CREATE TABLE runs (
  id                      UUID PRIMARY KEY,
  goal                    TEXT NOT NULL,
  status                  run_status NOT NULL DEFAULT 'active',
  token_budget_total      INT  NOT NULL,
  token_budget_remaining  INT  NOT NULL,
  tokens_used             INT  NOT NULL DEFAULT 0,
  next_seq                BIGINT NOT NULL DEFAULT 0,
  submitted_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
  completed_at            TIMESTAMPTZ
);

CREATE TABLE tasks (
  id                UUID PRIMARY KEY,
  run_id            UUID NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
  parent_id         UUID REFERENCES tasks(id),
  spawn_seq         INT,                      -- parent's journal seq that created this
  child_index       INT,                      -- position within that spawn round
  prompt            TEXT NOT NULL,
  status            task_status NOT NULL DEFAULT 'pending',
  attempt           INT  NOT NULL DEFAULT 0,
  depth             INT  NOT NULL DEFAULT 0,   -- parent.depth + 1, set at insert
  pending_children  INT  NOT NULL DEFAULT 0,
  model_tier        TEXT NOT NULL,            -- 'flash' | 'pro'
  assigned_worker   TEXT,
  lease_expires_at  TIMESTAMPTZ,
  result            TEXT,
  error             TEXT,
  created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE outbox (
  id           BIGSERIAL PRIMARY KEY,
  routing_key  TEXT  NOT NULL,
  task_id      UUID  NOT NULL,
  payload      JSONB NOT NULL,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- `id` is the GLOBAL publish order and the Kafka watermark; `seq` is the per-run,
-- gapless cursor SSE clients hold for ?from=N. They are not interchangeable: runs
-- interleave, so a per-run cursor cannot express "everything before this point has
-- been published".
CREATE TABLE events (
  id          BIGSERIAL,
  run_id      UUID   NOT NULL,
  seq         BIGINT NOT NULL,
  type        TEXT   NOT NULL,
  payload     JSONB  NOT NULL,
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (run_id, seq)
);
CREATE UNIQUE INDEX ON events (id);

-- The journal. result IS NULL means "intent recorded, outcome unknown" — the
-- ambiguity requires explicit handling. PK (task_id, seq) is what makes a second writer
-- at one step a hard error rather than a tunable race: only the worker writes
-- intents, and the coordinator's only write is the UPDATE filling in a spawn result.
CREATE TABLE task_events (
  task_id      UUID   NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
  seq          INT    NOT NULL,    -- step ordinal within the agent loop
  kind         TEXT   NOT NULL,    -- 'model_call' | 'tool_call' | 'spawn'
  request_hash TEXT   NOT NULL,    -- determinism check on replay
  request      JSONB  NOT NULL,
  result       JSONB,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (task_id, seq)
);

-- The side-effect ledger, and the authoritative dedupe record (the file at
-- WORKSPACE_ROOT/<run_id>/side-effects.log is evidence, not mechanism).
-- claimed_by is NOT NULL: the abandoned-claim reclaim path keys on it.
CREATE TABLE tool_calls (
  idem_key    TEXT PRIMARY KEY,
  run_id      UUID NOT NULL,
  task_id     UUID NOT NULL,
  step_seq    INT  NOT NULL,
  tool_name   TEXT NOT NULL,
  args_hash   TEXT NOT NULL,
  claimed_by  TEXT NOT NULL,        -- worker that owns the execution
  claimed_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  result      JSONB,                -- NULL = claimed, outcome unknown
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Observability only; nothing dispatches on it. No status column — liveness is
-- derived from last_heartbeat staleness, and a second representation of
-- that could only ever disagree with the timestamp.
CREATE TABLE workers (
  id              TEXT PRIMARY KEY,
  tiers           TEXT[] NOT NULL,
  in_flight       INT NOT NULL DEFAULT 0,
  last_heartbeat  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE publisher_state (
  id             INT PRIMARY KEY DEFAULT 1,
  last_event_id  BIGINT NOT NULL DEFAULT 0,
  CHECK (id = 1)
);
INSERT INTO publisher_state (id, last_event_id) VALUES (1, 0);

CREATE INDEX ON tasks (status, run_id);
CREATE INDEX ON tasks (parent_id);
CREATE INDEX ON tasks (lease_expires_at) WHERE status = 'running';
CREATE INDEX ON tasks (updated_at) WHERE status = 'pending';
CREATE INDEX ON tasks (parent_id, spawn_seq);      -- fan-in aggregate
-- Not optional: the stuck-pending reaper runs NOT EXISTS (SELECT 1 FROM outbox
-- WHERE task_id = t.id) per candidate, which is a sequential scan of the outbox
-- for every one of them without this.
CREATE INDEX ON outbox (task_id);
