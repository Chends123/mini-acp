-- Authoritative PostgreSQL schema v2 for Mini-ACP.
-- Logical links only; referential invariants are enforced by Coordinator ACID transactions and AssertInvariants.

CREATE TABLE IF NOT EXISTS nodes (
    node_id         TEXT PRIMARY KEY CHECK (char_length(btrim(node_id)) > 0),
    flavor          TEXT NOT NULL,
    gpu_model       TEXT NOT NULL,
    total_gpus      INTEGER NOT NULL CHECK (total_gpus >= 0),
    admin_state     TEXT NULL CHECK (admin_state IN ('CORDONED', 'DOWN')),
    k8s_state       TEXT NOT NULL CHECK (k8s_state IN ('READY', 'CORDONED', 'DOWN')),
    state           TEXT NOT NULL CHECK (state IN ('READY', 'CORDONED', 'DOWN')),
    node_epoch      BIGINT NOT NULL DEFAULT 1 CHECK (node_epoch >= 1),
    last_k8s_rv     BIGINT NOT NULL DEFAULT 0 CHECK (last_k8s_rv >= 0),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS gpu_slots (
    node_id         TEXT NOT NULL CHECK (char_length(btrim(node_id)) > 0),
    slot_index      INTEGER NOT NULL CHECK (slot_index >= 0),
    task_id         UUID NULL,
    attempt_no      INTEGER NULL,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (node_id, slot_index),
    CHECK ((task_id IS NULL AND attempt_no IS NULL) OR (task_id IS NOT NULL AND attempt_no >= 1))
);
CREATE INDEX IF NOT EXISTS idx_gpu_slots_task_id ON gpu_slots (task_id) WHERE task_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS node_reservations (
    node_id         TEXT PRIMARY KEY CHECK (char_length(btrim(node_id)) > 0),
    task_id         UUID NOT NULL UNIQUE,
    reserved_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS tasks (
    task_id             UUID PRIMARY KEY,
    idempotency_key     TEXT UNIQUE CHECK (idempotency_key IS NULL OR (char_length(idempotency_key) BETWEEN 1 AND 128)),
    payload_hash        TEXT NOT NULL CHECK (char_length(payload_hash) = 64),
    name                TEXT NOT NULL CHECK (char_length(regexp_replace(name, '^\s+|\s+$', '', 'g')) BETWEEN 1 AND 128),
    gpu_count           INTEGER NOT NULL CHECK (gpu_count > 0),
    flavor              TEXT NOT NULL DEFAULT '',
    priority            INTEGER NOT NULL DEFAULT 1 CHECK (priority IN (0, 1, 2)),
    run_duration_sec    INTEGER NOT NULL DEFAULT 30 CHECK (run_duration_sec BETWEEN 1 AND 86400),
    status              TEXT NOT NULL CHECK (status IN ('QUEUED', 'RUNNING', 'COMPLETED', 'CANCELED', 'FAILED')),
    wait_reason         TEXT NOT NULL DEFAULT 'WAITING_FOR_SCHEDULER',
    assigned_node_id    TEXT NULL,
    current_attempt     INTEGER NOT NULL DEFAULT 0 CHECK (current_attempt >= 0),
    max_retries         INTEGER NOT NULL DEFAULT 3 CHECK (max_retries BETWEEN 0 AND 10),
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at          TIMESTAMPTZ NULL,
    finished_at         TIMESTAMPTZ NULL,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_tasks_active_queue ON tasks (status, created_at, task_id) WHERE status IN ('QUEUED', 'RUNNING');

CREATE TABLE IF NOT EXISTS task_attempts (
    task_id         UUID NOT NULL,
    attempt_no      INTEGER NOT NULL CHECK (attempt_no >= 1),
    job_name        TEXT NOT NULL UNIQUE CHECK (char_length(job_name) BETWEEN 1 AND 63),
    node_id         TEXT NOT NULL CHECK (char_length(btrim(node_id)) > 0),
    node_epoch      BIGINT NOT NULL CHECK (node_epoch >= 1),
    gpu_indices     INTEGER[] NOT NULL CHECK (cardinality(gpu_indices) >= 1 AND array_position(gpu_indices, NULL) IS NULL),
    status          TEXT NOT NULL CHECK (status IN ('RUNNING', 'COMPLETED', 'CANCELED', 'EVICTED')),
    k8s_phase       TEXT NOT NULL DEFAULT 'Pending',
    evict_reason    TEXT NOT NULL DEFAULT '',
    started_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at     TIMESTAMPTZ NULL,
    PRIMARY KEY (task_id, attempt_no)
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_task_attempts_one_running ON task_attempts (task_id) WHERE status = 'RUNNING';
CREATE INDEX IF NOT EXISTS idx_task_attempts_running_node ON task_attempts (node_id, task_id) WHERE status = 'RUNNING';
