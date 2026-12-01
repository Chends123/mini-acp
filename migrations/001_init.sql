-- Authoritative PostgreSQL schema v2 for Mini-ACP.
-- Logical links only; referential invariants are enforced by Coordinator ACID transactions and AssertInvariants.

CREATE TABLE nodes (
    node_id         TEXT PRIMARY KEY,
    flavor          TEXT NOT NULL,
    gpu_model       TEXT NOT NULL,
    total_gpus      INTEGER NOT NULL CHECK (total_gpus >= 0),
    admin_state     TEXT NULL CHECK (admin_state IN ('CORDONED', 'DOWN')),
    k8s_state       TEXT NOT NULL CHECK (k8s_state IN ('READY', 'CORDONED', 'DOWN')),
    state           TEXT NOT NULL CHECK (state IN ('READY', 'CORDONED', 'DOWN')),
    node_epoch      BIGINT NOT NULL DEFAULT 1,
    last_k8s_rv     BIGINT NOT NULL DEFAULT 0,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE gpu_slots (
    node_id         TEXT NOT NULL,
    slot_index      INTEGER NOT NULL CHECK (slot_index >= 0),
    task_id         UUID NULL,
    attempt_no      INTEGER NULL,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (node_id, slot_index)
);
CREATE INDEX idx_gpu_slots_task_id ON gpu_slots (task_id) WHERE task_id IS NOT NULL;

CREATE TABLE node_reservations (
    node_id         TEXT PRIMARY KEY,
    task_id         UUID NOT NULL UNIQUE,
    reserved_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE tasks (
    task_id             UUID PRIMARY KEY,
    idempotency_key     TEXT UNIQUE,
    payload_hash        TEXT NOT NULL,
    name                TEXT NOT NULL CHECK (char_length(trim(name)) > 0),
    gpu_count           INTEGER NOT NULL CHECK (gpu_count > 0),
    flavor              TEXT NOT NULL DEFAULT '',
    priority            INTEGER NOT NULL DEFAULT 1 CHECK (priority IN (0, 1, 2)),
    run_duration_sec    INTEGER NOT NULL DEFAULT 30 CHECK (run_duration_sec BETWEEN 1 AND 86400),
    status              TEXT NOT NULL CHECK (status IN ('QUEUED', 'RUNNING', 'COMPLETED', 'CANCELED', 'FAILED')),
    wait_reason         TEXT NOT NULL DEFAULT 'WAITING_FOR_SCHEDULER',
    assigned_node_id    TEXT NULL,
    current_attempt     INTEGER NOT NULL DEFAULT 0,
    max_retries         INTEGER NOT NULL DEFAULT 3 CHECK (max_retries BETWEEN 0 AND 10),
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at          TIMESTAMPTZ NULL,
    finished_at         TIMESTAMPTZ NULL,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_tasks_active_queue ON tasks (status, created_at, task_id) WHERE status IN ('QUEUED', 'RUNNING');

CREATE TABLE task_attempts (
    task_id         UUID NOT NULL,
    attempt_no      INTEGER NOT NULL CHECK (attempt_no >= 1),
    job_name        TEXT NOT NULL UNIQUE,
    node_id         TEXT NOT NULL,
    node_epoch      BIGINT NOT NULL,
    gpu_indices     INTEGER[] NOT NULL,
    status          TEXT NOT NULL CHECK (status IN ('RUNNING', 'COMPLETED', 'CANCELED', 'EVICTED')),
    k8s_phase       TEXT NOT NULL DEFAULT 'Pending',
    evict_reason    TEXT NOT NULL DEFAULT '',
    started_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at     TIMESTAMPTZ NULL,
    PRIMARY KEY (task_id, attempt_no)
);
