-- 0. ratchet_schema_version
CREATE TABLE IF NOT EXISTS ratchet_schema_version
(
    version VARCHAR(20) NOT NULL,
    applied_at TIMESTAMPTZ(6) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    description VARCHAR(200) NOT NULL,
    checksum VARCHAR(64),
    CONSTRAINT pk_ratchet_schema_version PRIMARY KEY (version)
);

-- 1. scheduler_node
CREATE TABLE IF NOT EXISTS scheduler_node
(
    node_id VARCHAR(64) NOT NULL,
    heartbeat_ts TIMESTAMPTZ(6) NOT NULL,
    started_at TIMESTAMPTZ(6) NOT NULL,
    CONSTRAINT pk_scheduler_node PRIMARY KEY (node_id)
);

CREATE INDEX IF NOT EXISTS idx_node_heartbeat ON scheduler_node (heartbeat_ts);

-- 2. scheduler_lock
CREATE TABLE IF NOT EXISTS scheduler_lock
(
    lock_name  VARCHAR(128) NOT NULL,
    owner_node VARCHAR(64)  NOT NULL,
    locked_at TIMESTAMPTZ(6) NOT NULL,
    expires_at TIMESTAMPTZ(6) NOT NULL,
    CONSTRAINT pk_scheduler_lock PRIMARY KEY (lock_name)
);

CREATE INDEX IF NOT EXISTS idx_lock_expires ON scheduler_lock (expires_at);

-- 3. scheduler_resource_limit
CREATE TABLE IF NOT EXISTS scheduler_resource_limit
(
    resource_name  VARCHAR(100) NOT NULL,
    max_concurrent INT          NOT NULL,
    retry_delay_ms INT          NOT NULL DEFAULT 5000,
    description    VARCHAR(255),
    created_at TIMESTAMPTZ(6) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ(6) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT pk_scheduler_resource_limit PRIMARY KEY (resource_name)
);

-- 3a. scheduler_recurring_job — recurring-master definitions.
-- Long-lived rows holding cron schedule, payload template, and runtime anchor
-- (next_fire) for each repeating job. Never executed itself — spawns child
-- rows on scheduler_job at fire time.
CREATE TABLE IF NOT EXISTS scheduler_recurring_job
(
    id                    uuid           NOT NULL,
    priority              INT            NOT NULL DEFAULT 2,
    max_retries           INT            NOT NULL DEFAULT 0,
    backoff_policy        TEXT           NOT NULL DEFAULT 'NONE',
    backoff_param_ms      INT            NOT NULL DEFAULT 0,
    timeout_sec           INT            NOT NULL DEFAULT 0,
    cron_expr             VARCHAR(64)    NOT NULL,
    zone_id               VARCHAR(32)    NOT NULL DEFAULT 'UTC',
    next_fire             TIMESTAMPTZ(6) NOT NULL,
    is_paused             BOOLEAN        NOT NULL DEFAULT FALSE,
    paused_at             TIMESTAMPTZ(6),
    payload               JSONB          NOT NULL,
    on_success_payload    JSONB,
    on_failure_payload    JSONB,
    business_key          TEXT,
    resource_name         VARCHAR(100),
    execution_target      VARCHAR(64),
    target_class          TEXT GENERATED ALWAYS AS (payload ->> 'target') STORED,
    method_name           TEXT GENERATED ALWAYS AS (payload ->> 'method') STORED,
    created_at            TIMESTAMPTZ(6) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    caller_principal      VARCHAR(255),
    encrypted_payload     BOOLEAN NOT NULL DEFAULT FALSE,
    misfire_policy        TEXT NOT NULL DEFAULT 'CATCH_UP',
    max_catch_up_executions INT NOT NULL DEFAULT 11,
    overlap_policy        TEXT NOT NULL DEFAULT 'ALLOW',
    CONSTRAINT pk_scheduler_recurring_job PRIMARY KEY (id),
    CONSTRAINT chk_rec_priority CHECK (priority BETWEEN 0 AND 4),
    CONSTRAINT chk_rec_backoff_policy CHECK (backoff_policy IN ('NONE', 'FIXED', 'EXPONENTIAL')),
    CONSTRAINT chk_rec_overlap_policy CHECK (overlap_policy IN ('ALLOW', 'SKIP')),
    CONSTRAINT chk_rec_misfire_policy CHECK (
        (misfire_policy = 'CATCH_UP' AND max_catch_up_executions >= 1)
        OR (misfire_policy IN ('SKIP', 'FIRE_ONCE') AND max_catch_up_executions = 0)
    )
);

-- Claim index: partial on unpaused rows for FOR UPDATE SKIP LOCKED scan efficiency.
CREATE INDEX IF NOT EXISTS idx_rec_claim
    ON scheduler_recurring_job (next_fire)
    WHERE is_paused = FALSE;
CREATE INDEX IF NOT EXISTS idx_rec_business_key
    ON scheduler_recurring_job (business_key);
CREATE INDEX IF NOT EXISTS idx_rec_target_class
    ON scheduler_recurring_job (target_class);

-- 3b. scheduler_recurring_job_archive.
-- Denormalized snapshot written atomically with the DELETE from
-- scheduler_recurring_job. No FK back to the live table.
CREATE TABLE IF NOT EXISTS scheduler_recurring_job_archive
(
    id                    uuid           NOT NULL,
    cron_expr             VARCHAR(64)    NOT NULL,
    zone_id               VARCHAR(32)    NOT NULL,
    payload               JSONB          NOT NULL,
    on_success_payload    JSONB,
    on_failure_payload    JSONB,
    business_key          TEXT,
    execution_target      VARCHAR(64),
    created_at            TIMESTAMPTZ(6) NOT NULL,
    caller_principal      VARCHAR(255),
    archived_at           TIMESTAMPTZ(6) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    archive_reason        TEXT           NOT NULL,
    CONSTRAINT pk_scheduler_recurring_job_archive PRIMARY KEY (id),
    CONSTRAINT chk_recurring_archive_reason CHECK (archive_reason IN ('CANCELED', 'EXHAUSTED'))
);

CREATE INDEX IF NOT EXISTS idx_archive_rec_business_key
    ON scheduler_recurring_job_archive (business_key);
CREATE INDEX IF NOT EXISTS idx_archive_rec_archived_at
    ON scheduler_recurring_job_archive (archived_at);

-- 4. scheduler_job — COLD metadata + terminal fields.
-- Live queue state (status, scheduled_time, picked_*, attempts, version, last_error,
-- paused_from_status, updated_at) lives on scheduler_job_queue instead. Immutable
-- job-shape fields are duplicated on scheduler_job_queue for the claim-path DTO —
-- no mutation path writes them in both places.
CREATE TABLE IF NOT EXISTS scheduler_job
(
    row_version INT NOT NULL DEFAULT 0,
    job_id                uuid NOT NULL,
    -- Immutable job-shape fields (duplicated on scheduler_job_queue per §duplication rule).
    job_type              TEXT        NOT NULL,
    priority              INT         NOT NULL DEFAULT 2,
    max_retries           INT         NOT NULL DEFAULT 0,
    backoff_policy        TEXT        NOT NULL DEFAULT 'NONE',
    backoff_param_ms      INT         NOT NULL DEFAULT 0,
    timeout_sec           INT         NOT NULL DEFAULT 0,
    cron_expr             VARCHAR(64) NOT NULL DEFAULT '',
    zone_id               VARCHAR(32) NOT NULL DEFAULT 'UTC',
    -- Payload + params (batch-result slot filling is the sole payload mutation after enqueue).
    payload               JSONB NOT NULL,
    params                JSONB,
    -- W3C TraceContext carrier captured at enqueue time; passed to TracingCollector at execution
    -- start so distributed spans are parented to the submitting caller's trace.
    trace_context         JSONB,
    target_class          TEXT GENERATED ALWAYS AS (payload ->> 'target') STORED,
    method_name           TEXT GENERATED ALWAYS AS (payload ->> 'method') STORED,
    idempotency_key       VARCHAR(36) NOT NULL,
    -- business_key is immutable after enqueue; active-uniqueness owned by
    -- scheduler_business_key_reservation (not a UNIQUE KEY here anymore).
    business_key          TEXT,
    resource_name         VARCHAR(100),
    -- Immutable routing label: which configured executor pool runs the job. NULL = inherit the
    -- deployment default. Denormalized onto scheduler_job_queue for the claim projection. Reserved
    -- values 'platform'/'virtual' today; stored as a string so future named pools need no migration.
    execution_target      VARCHAR(64),
    on_success_payload    JSONB,
    on_failure_payload    JSONB,
    depends_on            uuid,
    superseded_by         uuid,
    created_at TIMESTAMPTZ(6) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    -- Captured at creation from jakarta.security.enterprise.SecurityContext when resolvable; null
    -- otherwise. No enforcement performed — see JobSchedulerService Javadoc.
    caller_principal      VARCHAR(255),
    -- Terminal fields — NULL while live; set exactly once at terminal transition; only
    -- cleared by resetFailedToPending. Archival / deleteDlqOlderThan use terminated_at.
    -- terminal_error is the cold survivor of scheduler_job_queue.last_error: lifecycle
    -- copies last_error → terminal_error before deleting the queue row.
    claim_seq BIGINT NOT NULL DEFAULT 0,
    canceled_claim_seq BIGINT NULL,
    completion_token UUID NULL,
    terminal_status       TEXT,
    terminal_error        TEXT,
    total_attempts        INT,
    terminated_at TIMESTAMPTZ(6),
    execution_start_time TIMESTAMPTZ(6),
    execution_end_time TIMESTAMPTZ(6),
    execution_duration_ms BIGINT,
    queue_wait_ms         BIGINT,
    job_result JSONB,
    result_type           VARCHAR(100),
    -- Recurring-child lineage pointer. Set for child rows spawned by a recurring master; NULL
    -- elsewhere. Intentionally unconstrained so the lineage id survives master cancellation or
    -- exhaustion and remains resolvable through scheduler_recurring_job_archive.
    recurring_master_id   uuid,
    -- Per-row payload-encryption metadata (cleartext by design). encrypted_payload marks whether
    -- this row's protected surfaces are ciphertext; encryption_key_id records the key the
    -- creation-time payload was written under, so a key cannot be retired while a live row still
    -- references it.
    encrypted_payload     boolean       NOT NULL DEFAULT FALSE,
    encryption_key_id     varchar(256),
    CONSTRAINT pk_scheduler_job PRIMARY KEY (job_id),
    CONSTRAINT uk_idempotency_key UNIQUE (idempotency_key),
    CONSTRAINT chk_job_type CHECK (job_type IN
                                   ('SINGLE', 'RECURRING', 'BATCH_PARENT', 'BATCH_CHILD',
                                    'CHAIN_STEP', 'WORKFLOW_BRANCH', 'WORKFLOW_JOIN')),
    CONSTRAINT chk_job_priority CHECK (priority BETWEEN 0 AND 4),
    CONSTRAINT chk_backoff_policy CHECK (backoff_policy IN ('NONE', 'FIXED', 'EXPONENTIAL')),
    CONSTRAINT chk_terminal_status CHECK (terminal_status IS NULL OR terminal_status IN ('SUCCEEDED', 'FAILED', 'CANCELED'))
);

-- 4a. Hot authoritative queue state for executable jobs.
-- Row exists iff the job is live (PENDING / RUNNING / PAUSED). DELETED at terminal.
-- All claim, pickup, retry, orphan, pause, resume reads and writes target this table.
-- Immutable job-shape fields (job_type, priority, business_key, timeout_sec,
-- max_retries) are denormalized from scheduler_job for single-table claim DTO
-- population — they are set at enqueue and never mutated.
CREATE TABLE IF NOT EXISTS scheduler_job_queue
(
    claim_seq BIGINT NOT NULL DEFAULT 0,
    crash_count INT NOT NULL DEFAULT 0,
    target_missing_since TIMESTAMPTZ(6) NULL,
    job_id             uuid         NOT NULL,
    status             TEXT         NOT NULL DEFAULT 'PENDING',
    job_type           TEXT         NOT NULL,
    priority           INT          NOT NULL DEFAULT 2,
    scheduled_time     TIMESTAMPTZ(6) NOT NULL,
    business_key       TEXT,
    timeout_sec        INT          NOT NULL DEFAULT 0,
    max_retries        INT          NOT NULL DEFAULT 0,
    attempts           INT          NOT NULL DEFAULT 0,
    picked_by          VARCHAR(64),
    picked_at          TIMESTAMPTZ(6),
    paused_from_status TEXT,
    last_error         TEXT,
    version            INT          NOT NULL DEFAULT 0,
    updated_at         TIMESTAMPTZ(6) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    signal_key              VARCHAR(255),
    signal_timeout          TIMESTAMPTZ(6),
    signal_payload          TEXT,
    signal_payload_type     VARCHAR(16),
    signal_outcome          VARCHAR(32),
    signal_rejection_reason TEXT,
    signal_delivered_at     TIMESTAMPTZ,
    signal_delivered_by     VARCHAR(255),
    signal_delivery_id      VARCHAR(36),
    -- Denormalized from scheduler_job: claim-time routing label read into JobClaimDto.
    execution_target        VARCHAR(64),
    CONSTRAINT pk_scheduler_job_queue PRIMARY KEY (job_id),
    CONSTRAINT chk_queue_status CHECK (status IN ('PENDING', 'RUNNING', 'PAUSED', 'WAITING')),
    CONSTRAINT chk_queue_job_type CHECK (job_type IN
                                         ('SINGLE', 'RECURRING', 'BATCH_PARENT', 'BATCH_CHILD',
                                          'CHAIN_STEP', 'WORKFLOW_BRANCH', 'WORKFLOW_JOIN')),
    CONSTRAINT chk_queue_priority CHECK (priority BETWEEN 0 AND 4),
    CONSTRAINT chk_queue_paused_from_status CHECK (paused_from_status IS NULL OR paused_from_status IN ('PENDING', 'RUNNING', 'PAUSED')),
    CONSTRAINT fk_job_queue_job FOREIGN KEY (job_id) REFERENCES scheduler_job (job_id) ON DELETE CASCADE
);

-- Hot-path claim index. Partial on PENDING — RUNNING and PAUSED rows are not claim
-- candidates and inflate write amplification if covered.
CREATE INDEX IF NOT EXISTS idx_claim_executable
    ON scheduler_job_queue (job_type, scheduled_time ASC, priority DESC, job_id ASC)
    WHERE status = 'PENDING';

-- Priority-ordered claims for one job type with priority boosting disabled.
-- Retain idx_claim_executable for selective due-time scans and boosted claims.
CREATE INDEX IF NOT EXISTS idx_claim_pending_priority
    ON scheduler_job_queue (job_type, priority DESC, scheduled_time ASC, job_id ASC)
    WHERE status = 'PENDING';


-- Orphan-detection scan: status='RUNNING' AND picked_at < cutoff AND picked_by NOT IN (alive).
CREATE INDEX IF NOT EXISTS idx_queue_orphan
    ON scheduler_job_queue (status, picked_at, picked_by);

CREATE INDEX IF NOT EXISTS idx_signal_key_status
    ON scheduler_job_queue (signal_key, status);

CREATE INDEX IF NOT EXISTS idx_signal_timeout_status
    ON scheduler_job_queue (status, signal_timeout);

CREATE INDEX IF NOT EXISTS idx_signal_delivery_id
    ON scheduler_job_queue (signal_delivery_id);

-- 4b. Business-key active-uniqueness reservation table.
-- Authoritative ownership lookup for active business keys. The main scheduler_job.business_key
-- column remains for observability and archive/search projections; uniqueness is enforced here.
CREATE TABLE IF NOT EXISTS scheduler_business_key_reservation
(
    business_key TEXT NOT NULL,
    owner_job_id uuid NOT NULL,
    owner_table TEXT NOT NULL,
    reserved_at TIMESTAMPTZ(6) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    held_until     TIMESTAMPTZ(6),
    held_by_node   VARCHAR(64),
    held_claim_seq BIGINT,
    CONSTRAINT pk_scheduler_business_key_reservation PRIMARY KEY (business_key),
    CONSTRAINT chk_bk_owner_table CHECK (owner_table IN ('QUEUE', 'RECURRING'))
    -- owner_job_id is polymorphic across scheduler_job (QUEUE owner) and
    -- scheduler_recurring_job (RECURRING owner); the FK is dropped at the application layer
    -- because no single parent table exists. Running cancellation may keep a hold until the body
    -- ends; other cancel paths delete it.
);

CREATE INDEX IF NOT EXISTS idx_bk_owner ON scheduler_business_key_reservation (owner_job_id);
CREATE INDEX IF NOT EXISTS idx_bk_held_until ON scheduler_business_key_reservation (held_until)
    WHERE held_until IS NOT NULL;

-- Lookup/relationship indexes (cold).
CREATE INDEX IF NOT EXISTS idx_job_depends_on ON scheduler_job (depends_on, job_id);
CREATE INDEX IF NOT EXISTS idx_job_superseded_by ON scheduler_job (superseded_by);
-- business_key is observability-only here; uniqueness is in scheduler_business_key_reservation.
CREATE INDEX IF NOT EXISTS idx_job_business_key ON scheduler_job (business_key);
-- Audit / archival indexes.
CREATE INDEX IF NOT EXISTS idx_job_created_at ON scheduler_job (created_at);
-- Archival / deleteDlqOlderThan scan (terminal_status, terminated_at).
CREATE INDEX IF NOT EXISTS idx_job_terminal ON scheduler_job (terminal_status, terminated_at);
-- Child lineage pointer to recurring master.
CREATE INDEX IF NOT EXISTS idx_job_recurring_terminal ON scheduler_job (recurring_master_id, terminal_status);
-- Indexed for the key-rotation drain check (WHERE encryption_key_id = ? AND status NOT IN (...)).
CREATE INDEX IF NOT EXISTS idx_job_encryption_key_id ON scheduler_job (encryption_key_id);
-- DROPPED: idx_target_class and idx_method_name were debug-only and added measurable
-- write amplification on the hot insert path. See ddl/postgresql-debug-indexes.sql for
-- the optional companion file that adds them back when needed.
-- DROPPED (moved to scheduler_job_queue): idx_job_claim_cover, idx_recurring_due,
-- idx_job_recurring_composite, idx_job_picked_by, idx_job_due, idx_job_priority_due,
-- idx_job_updated_at, idx_job_poll_composite.
-- DROPPED (ownership moved to scheduler_business_key_reservation): idx_job_active_business_key.

-- 5. scheduler_job_tag
CREATE TABLE IF NOT EXISTS scheduler_job_tag
(
    job_id uuid        NOT NULL,
    tag    VARCHAR(64) NOT NULL,
    CONSTRAINT pk_scheduler_job_tag PRIMARY KEY (job_id, tag)
    -- No fk_job_tag_job — job_id is polymorphic between scheduler_job (executable jobs) and
    -- scheduler_recurring_job (annotation-registered recurring masters carry tags).
);

-- Support run-status and other tag-first aggregations.
CREATE INDEX IF NOT EXISTS idx_job_tag_tag_job ON scheduler_job_tag (tag, job_id);

-- 6. scheduler_batch
CREATE TABLE IF NOT EXISTS scheduler_batch
(
    batch_id             uuid    NOT NULL,
    total_items          INT     NOT NULL DEFAULT 0,
    completed_items      INT     NOT NULL DEFAULT 0,
    failed_items         INT     NOT NULL DEFAULT 0,
    child_run_time_ms    BIGINT NOT NULL DEFAULT 0,
    completion_processed BOOLEAN NOT NULL DEFAULT FALSE,
    version              INT     NOT NULL DEFAULT 0,
    progress_hook TEXT,
    reducer TEXT NULL,
    fold_claimed_at TIMESTAMPTZ NULL,
    partition_set_id uuid NULL,
    generation INT NULL,
    CONSTRAINT pk_scheduler_batch PRIMARY KEY (batch_id),
    CONSTRAINT fk_batch_job FOREIGN KEY (batch_id) REFERENCES scheduler_job (job_id) ON DELETE CASCADE
);

-- 7. scheduler_batch_metrics
CREATE TABLE IF NOT EXISTS scheduler_batch_metrics
(
    batch_id           uuid   NOT NULL,
    total_duration_ms  BIGINT,
    child_execution_ms BIGINT,
    overhead_ms        BIGINT,
    child_count        INT    NOT NULL DEFAULT 0,
    success_count      INT    NOT NULL DEFAULT 0,
    failure_count      INT    NOT NULL DEFAULT 0,
    started_at TIMESTAMPTZ(6),
    completed_at TIMESTAMPTZ(6),
    version            INT    NOT NULL DEFAULT 0,
    CONSTRAINT pk_scheduler_batch_metrics PRIMARY KEY (batch_id),
    CONSTRAINT fk_batch_metrics_job FOREIGN KEY (batch_id) REFERENCES scheduler_job (job_id) ON DELETE CASCADE
);

-- Proof of an owned guarded failure, retained with the live scheduler job.
CREATE TABLE IF NOT EXISTS scheduler_job_completion_receipt
(
    job_id UUID NOT NULL,
    completion_token UUID NOT NULL,
    claim_seq BIGINT NOT NULL,
    terminal_status TEXT NOT NULL,
    CONSTRAINT pk_job_completion_receipt PRIMARY KEY (job_id, completion_token),
    CONSTRAINT fk_completion_receipt_job FOREIGN KEY (job_id)
        REFERENCES scheduler_job (job_id) ON DELETE CASCADE
);

-- 8. scheduler_job_execution
CREATE TABLE IF NOT EXISTS scheduler_job_execution
(
    id            uuid        NOT NULL,
    job_id        uuid        NOT NULL,
    attempt       INT         NOT NULL,
    node_id       VARCHAR(64) NOT NULL,
    started_at TIMESTAMPTZ(6) NOT NULL,
    ended_at TIMESTAMPTZ(6),
    claim_seq     BIGINT NULL,
    cancel_accepted_at TIMESTAMPTZ(6) NULL,
    status        TEXT        NOT NULL DEFAULT 'RUNNING',
    error_message TEXT,
    error_class   VARCHAR(255),
    duration_ms   BIGINT,
    CONSTRAINT pk_scheduler_job_execution PRIMARY KEY (id),
    CONSTRAINT chk_execution_status CHECK (status IN ('RUNNING', 'SUCCEEDED', 'FAILED', 'CANCELED')),
    CONSTRAINT fk_execution_job FOREIGN KEY (job_id) REFERENCES scheduler_job (job_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_job_execution_job ON scheduler_job_execution (job_id);
CREATE INDEX IF NOT EXISTS idx_job_execution_node ON scheduler_job_execution (node_id, started_at);
CREATE INDEX IF NOT EXISTS idx_job_execution_status ON scheduler_job_execution (status, started_at);

-- 9. scheduler_job_log
CREATE TABLE IF NOT EXISTS scheduler_job_log
(
    log_id  uuid       NOT NULL,
    job_id  uuid       NOT NULL,
    ts TIMESTAMPTZ(6) NOT NULL,
    level   VARCHAR(8) NOT NULL,
    message TEXT       NOT NULL,
    mdc TEXT,
    encrypted_message BOOLEAN NOT NULL DEFAULT FALSE,
    message_key_id VARCHAR(256) NULL,
    encrypted_mdc BOOLEAN NOT NULL DEFAULT FALSE,
    mdc_key_id VARCHAR(256) NULL,
    CONSTRAINT pk_scheduler_job_log PRIMARY KEY (log_id),
    CONSTRAINT fk_log_job FOREIGN KEY (job_id) REFERENCES scheduler_job (job_id) ON DELETE CASCADE,
    CONSTRAINT chk_log_level CHECK (level IN ('TRACE', 'DEBUG', 'INFO', 'WARN', 'ERROR'))
);

CREATE INDEX IF NOT EXISTS idx_joblog_job_ts ON scheduler_job_log (job_id, ts);
CREATE INDEX IF NOT EXISTS idx_joblog_ts ON scheduler_job_log (ts);
CREATE INDEX IF NOT EXISTS idx_joblog_message_key_id ON scheduler_job_log (message_key_id);
CREATE INDEX IF NOT EXISTS idx_joblog_mdc_key_id ON scheduler_job_log (mdc_key_id);

-- 10. scheduler_job_archive
CREATE TABLE IF NOT EXISTS scheduler_job_archive
(
    archive_id              uuid   NOT NULL,
    original_job_id         uuid   NOT NULL,
    final_status            TEXT   NOT NULL,
    job_type                TEXT   NOT NULL,
    priority                INT    NOT NULL,
    total_attempts          INT    NOT NULL DEFAULT 0,
    max_retries             INT    NOT NULL DEFAULT 0,
    backoff_policy          TEXT   NOT NULL DEFAULT 'NONE',
    backoff_param_ms        INT    NOT NULL DEFAULT 0,
    timeout_sec             INT    NOT NULL DEFAULT 0,
    target_class            TEXT,
    method_name             VARCHAR(128),
    business_key            TEXT,
    cron_expr               VARCHAR(64),
    zone_id                 VARCHAR(32),
    original_scheduled_time TIMESTAMPTZ(6) NOT NULL,
    original_created_at TIMESTAMPTZ(6) NOT NULL,
    first_execution_time TIMESTAMPTZ(6),
    completion_time TIMESTAMPTZ(6),
    total_execution_time_ms BIGINT,
    queue_wait_ms           BIGINT,
    archived_at TIMESTAMPTZ(6) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    archived_by             VARCHAR(64),
    archive_reason          VARCHAR(128),
    job_result TEXT,
    result_type             VARCHAR(100),
    final_error             TEXT,
    payload_summary         TEXT,
    depended_on             uuid,
    superseded_by           uuid,
    tags                    TEXT,
    properties              TEXT,
    extension_state         TEXT,
    CONSTRAINT pk_scheduler_job_archive PRIMARY KEY (archive_id),
    CONSTRAINT chk_archive_status CHECK (final_status IN ('SUCCEEDED', 'FAILED', 'CANCELED')),
    CONSTRAINT chk_archive_job_type CHECK (job_type IN
                                           ('SINGLE', 'RECURRING', 'BATCH_PARENT', 'BATCH_CHILD',
                                           'CHAIN_STEP', 'WORKFLOW_BRANCH', 'WORKFLOW_JOIN')),
    CONSTRAINT chk_archive_priority CHECK (priority BETWEEN 0 AND 4),
    CONSTRAINT chk_archive_backoff_policy CHECK (backoff_policy IN ('NONE', 'FIXED', 'EXPONENTIAL'))
);

CREATE INDEX IF NOT EXISTS idx_archive_original_id ON scheduler_job_archive (original_job_id);
CREATE INDEX IF NOT EXISTS idx_archive_status ON scheduler_job_archive (final_status);
CREATE INDEX IF NOT EXISTS idx_archive_created_range ON scheduler_job_archive (original_created_at);
CREATE INDEX IF NOT EXISTS idx_archive_completed_range ON scheduler_job_archive (completion_time);
CREATE INDEX IF NOT EXISTS idx_archive_archived_at ON scheduler_job_archive (archived_at);
CREATE INDEX IF NOT EXISTS idx_archive_target_class ON scheduler_job_archive (target_class);
CREATE INDEX IF NOT EXISTS idx_archive_business_key ON scheduler_job_archive (business_key);
CREATE INDEX IF NOT EXISTS idx_archive_job_type ON scheduler_job_archive (job_type);
CREATE INDEX IF NOT EXISTS idx_archive_priority ON scheduler_job_archive (priority);

-- 11. scheduler_workflow_condition
CREATE TABLE IF NOT EXISTS scheduler_workflow_condition
(
    id                   uuid   NOT NULL,
    parent_job_id        uuid   NOT NULL,
    child_job_id         uuid   NOT NULL,
    condition_type       TEXT   NOT NULL,
    condition_expression TEXT,
    condition_priority   INT    NOT NULL DEFAULT 0,
    definition_order     INT    NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ(6) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT pk_scheduler_workflow_condition PRIMARY KEY (id),
    CONSTRAINT fk_workflow_parent FOREIGN KEY (parent_job_id) REFERENCES scheduler_job (job_id) ON DELETE CASCADE,
    CONSTRAINT fk_workflow_child FOREIGN KEY (child_job_id) REFERENCES scheduler_job (job_id) ON DELETE CASCADE,
    CONSTRAINT chk_condition_type CHECK (condition_type IN
                                         ('SUCCESS', 'FAILURE', 'CUSTOM', 'RESULT_VALUE',
                                          'BATCH_SUCCESS', 'BATCH_FAILURE', 'BATCH_SUCCESS_RATE',
                                          'BATCH_FAILURE_COUNT', 'BATCH_CUSTOM'))
);

CREATE INDEX IF NOT EXISTS idx_workflow_parent ON scheduler_workflow_condition (parent_job_id);
CREATE INDEX IF NOT EXISTS idx_workflow_child ON scheduler_workflow_condition (child_job_id);
CREATE INDEX IF NOT EXISTS idx_workflow_priority ON scheduler_workflow_condition (parent_job_id, condition_priority);
CREATE INDEX IF NOT EXISTS idx_workflow_evaluation_order ON scheduler_workflow_condition (parent_job_id, condition_priority, definition_order);

-- 12. scheduler_resource_permit
CREATE TABLE IF NOT EXISTS scheduler_resource_permit
(
    id            uuid         NOT NULL,
    resource_name VARCHAR(100) NOT NULL,
    job_id        uuid         NOT NULL,
    node_id       VARCHAR(64)  NOT NULL,
    acquired_at TIMESTAMPTZ(6) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT pk_scheduler_resource_permit PRIMARY KEY (id),
    CONSTRAINT fk_resource_permit_job FOREIGN KEY (job_id) REFERENCES scheduler_job (job_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_resource_permit_resource ON scheduler_resource_permit (resource_name);
CREATE INDEX IF NOT EXISTS idx_resource_permit_job ON scheduler_resource_permit (job_id);

-- 13. scheduler_job_properties — write-once indexed scalars (plaintext by design; no secrets)
CREATE TABLE IF NOT EXISTS scheduler_job_properties
(
    job_id       uuid          NOT NULL,
    property_key VARCHAR(255)  NOT NULL,
    value        VARCHAR(1024),
    CONSTRAINT pk_scheduler_job_properties PRIMARY KEY (job_id, property_key),
    CONSTRAINT fk_job_properties_job FOREIGN KEY (job_id) REFERENCES scheduler_job (job_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_property_kv ON scheduler_job_properties (property_key, value);

-- 14. scheduler_job_extension_state — mutable per-namespace blobs with per-row CAS; encrypted at
-- rest when payload encryption is configured (state holds ciphertext, encrypted_state /
-- encryption_key_id mirror the scheduler_job payload-encryption metadata columns)
CREATE TABLE IF NOT EXISTS scheduler_job_extension_state
(
    job_id            uuid         NOT NULL,
    namespace         VARCHAR(64)  NOT NULL,
    state             TEXT         NOT NULL,
    encrypted_state   BOOLEAN      NOT NULL DEFAULT FALSE,
    encryption_key_id VARCHAR(256),
    version           INT          NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ(6) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT pk_scheduler_job_extension_state PRIMARY KEY (job_id, namespace),
    CONSTRAINT fk_job_extension_state_job FOREIGN KEY (job_id) REFERENCES scheduler_job (job_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_extension_state_key_id ON scheduler_job_extension_state (encryption_key_id);

-- Permanent idempotency tombstones; deliberately independent of retained job history.
CREATE TABLE IF NOT EXISTS scheduler_idempotency_key (
    idempotency_key VARCHAR(36) NOT NULL,
    original_job_id UUID NOT NULL,
    reserved_at TIMESTAMPTZ NOT NULL,
    CONSTRAINT pk_scheduler_idempotency PRIMARY KEY (idempotency_key)
);

-- Durable terminal event outbox
CREATE TABLE IF NOT EXISTS scheduler_event_outbox
(
    event_id UUID NOT NULL,
    event_type VARCHAR(32) NOT NULL,
    job_id UUID NOT NULL,
    business_key TEXT NULL,
    recurring_master_id UUID NULL,
    job_type VARCHAR(32) NULL,
    priority VARCHAR(16) NULL,
    node_id VARCHAR(64) NULL,
    event_ts TIMESTAMPTZ(6) NOT NULL,
    execution_time_ms BIGINT NULL,
    error_message TEXT NULL,
    retry_attempt INT NOT NULL,
    created_at TIMESTAMPTZ(6) NOT NULL,
    CONSTRAINT pk_scheduler_event_outbox PRIMARY KEY (event_id)
);

CREATE INDEX IF NOT EXISTS idx_event_outbox_created
    ON scheduler_event_outbox (created_at, event_id);

CREATE TABLE IF NOT EXISTS scheduler_partition_set (
    set_id uuid NOT NULL,
    set_key VARCHAR(36) NOT NULL,
    name VARCHAR(255) NOT NULL,
    partition_count INT NOT NULL,
    latest_generation INT NOT NULL,
    latest_batch_id uuid NOT NULL,
    sealed_generation INT DEFAULT 0 NOT NULL,
    generation_started_at TIMESTAMPTZ(3) NOT NULL,
    owner_principal VARCHAR(255) NULL,
    version INT DEFAULT 0 NOT NULL,
    created_at TIMESTAMPTZ(3) NOT NULL,
    updated_at TIMESTAMPTZ(3) NOT NULL,
    CONSTRAINT pk_scheduler_partition_set PRIMARY KEY (set_id),
    CONSTRAINT uq_partition_set_key UNIQUE (set_key)
);

CREATE TABLE IF NOT EXISTS scheduler_partition (
    set_id uuid NOT NULL,
    partition_index INT NOT NULL,
    range_from BIGINT NOT NULL,
    range_to BIGINT NOT NULL,
    generation INT NOT NULL,
    child_job_id uuid NOT NULL,
    outcome VARCHAR(20) NULL,
    last_error TEXT NULL,
    checkpoint_json TEXT NULL,
    CONSTRAINT pk_scheduler_partition PRIMARY KEY (set_id, partition_index),
    CONSTRAINT fk_partition_set FOREIGN KEY (set_id) REFERENCES scheduler_partition_set (set_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_partition_child ON scheduler_partition (child_job_id);

CREATE INDEX IF NOT EXISTS idx_batch_partition_set ON scheduler_batch (partition_set_id);

-- Resource waiters deliberately have no foreign key: preserve park/terminal lock order.
CREATE TABLE IF NOT EXISTS scheduler_resource_waiter
(
    job_id        UUID NOT NULL,
    resource_name VARCHAR(100) NOT NULL,
    priority      INTEGER NOT NULL,
    wait_since    TIMESTAMPTZ(6) NOT NULL,
    lease_until   TIMESTAMPTZ(6) NOT NULL,
    CONSTRAINT pk_scheduler_resource_waiter PRIMARY KEY (job_id)
);

CREATE INDEX IF NOT EXISTS idx_resource_waiter_order ON scheduler_resource_waiter
    (resource_name, priority DESC, wait_since ASC, job_id ASC);

CREATE TABLE IF NOT EXISTS ratchet_upgrade_check (
    check_name VARCHAR(64) PRIMARY KEY,
    completed INTEGER NOT NULL
);

INSERT INTO ratchet_upgrade_check (check_name, completed) VALUES ('strip-stored-keys-v1', 0) ON CONFLICT (check_name) DO NOTHING;

INSERT INTO ratchet_upgrade_check (check_name, completed) VALUES ('normalize-job-tags-v2', 1) ON CONFLICT (check_name) DO NOTHING;
