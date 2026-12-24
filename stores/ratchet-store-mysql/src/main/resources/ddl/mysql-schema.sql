-- Ratchet scheduler schema for MySQL
-- Supported isolation: MySQL default REPEATABLE READ or READ COMMITTED.

-- 0. Schema version ledger (used by external migration tooling or an optional Ratchet migrator)
CREATE TABLE IF NOT EXISTS ratchet_schema_version
(
    version     VARCHAR(20)  NOT NULL,
    applied_at  DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    description VARCHAR(200) NOT NULL,
    checksum    VARCHAR(64)  NULL,
    PRIMARY KEY (version)
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4
  COLLATE = utf8mb4_unicode_ci;

-- 1. Cluster nodes
CREATE TABLE IF NOT EXISTS scheduler_node
(
    node_id      VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
    heartbeat_ts DATETIME(6) NOT NULL,
    started_at   DATETIME(6) NOT NULL,
    PRIMARY KEY (node_id),
    INDEX idx_node_heartbeat (heartbeat_ts)
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4
  COLLATE = utf8mb4_unicode_ci;

-- 2. Distributed locks
CREATE TABLE IF NOT EXISTS scheduler_lock
(
    lock_name  VARCHAR(128) COLLATE utf8mb4_bin NOT NULL,
    owner_node VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
    locked_at  DATETIME(6)  NOT NULL,
    expires_at DATETIME(6)  NOT NULL,
    PRIMARY KEY (lock_name),
    INDEX idx_lock_expires (expires_at)
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4
  COLLATE = utf8mb4_unicode_ci;

-- 3. Resource concurrency config
CREATE TABLE IF NOT EXISTS scheduler_resource_limit
(
    resource_name  VARCHAR(100) COLLATE utf8mb4_bin NOT NULL,
    max_concurrent INT          NOT NULL,
    retry_delay_ms INT          NOT NULL DEFAULT 5000,
    description    VARCHAR(255) NULL,
    created_at     DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at     DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (resource_name)
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4
  COLLATE = utf8mb4_unicode_ci;

-- 3a. Recurring job masters.
-- Long-lived definition rows holding the cron schedule, payload template, and runtime anchor
-- (next_fire) for each repeating job. A recurring master is never executed itself — it spawns
-- child rows on scheduler_job at fire time. Pause / resume / cancel use single-table primitives.
CREATE TABLE IF NOT EXISTS scheduler_recurring_job
(
    id                    BINARY(16)                                                        NOT NULL,
    priority              INT                                                               NOT NULL DEFAULT 2,
    max_retries           INT                                                               NOT NULL DEFAULT 0,
    backoff_policy        ENUM ('NONE','FIXED','EXPONENTIAL')                               NOT NULL DEFAULT 'NONE',
    backoff_param_ms      INT                                                               NOT NULL DEFAULT 0,
    timeout_sec           INT                                                               NOT NULL DEFAULT 0,
    cron_expr             VARCHAR(64)                                                       NOT NULL,
    zone_id               VARCHAR(32)                                                       NOT NULL DEFAULT 'UTC',
    next_fire             DATETIME(6)                                                       NOT NULL,
    is_paused             BOOLEAN                                                           NOT NULL DEFAULT FALSE,
    paused_at             DATETIME(6)                                                       NULL,
    payload               JSON                                                              NOT NULL,
    on_success_payload    JSON                                                              NULL,
    on_failure_payload    JSON                                                              NULL,
    business_key          VARCHAR(255) COLLATE utf8mb4_bin NULL,
    resource_name         VARCHAR(100) COLLATE utf8mb4_bin NULL,
    execution_target      VARCHAR(64) COLLATE utf8mb4_bin NULL,
    target_class          VARCHAR(255) GENERATED ALWAYS AS (JSON_UNQUOTE(JSON_EXTRACT(payload, '$.target'))) STORED,
    method_name           VARCHAR(128) GENERATED ALWAYS AS (JSON_UNQUOTE(JSON_EXTRACT(payload, '$.method'))) STORED,
    created_at            DATETIME(6)                                                       NOT NULL,
    caller_principal      VARCHAR(255) COLLATE utf8mb4_bin                                                      NULL,
    encrypted_payload     BOOLEAN                                                           NOT NULL DEFAULT FALSE,
    misfire_policy        ENUM ('SKIP','FIRE_ONCE','CATCH_UP')                              NOT NULL DEFAULT 'CATCH_UP',
    max_catch_up_executions INT                                                             NOT NULL DEFAULT 11,
    overlap_policy        ENUM ('ALLOW','SKIP')                                             NOT NULL DEFAULT 'ALLOW',
    PRIMARY KEY (id),
    CONSTRAINT chk_rec_priority CHECK (priority BETWEEN 0 AND 4),
    CONSTRAINT chk_rec_misfire_policy CHECK (
        (misfire_policy = 'CATCH_UP' AND max_catch_up_executions >= 1)
        OR (misfire_policy IN ('SKIP', 'FIRE_ONCE') AND max_catch_up_executions = 0)
    ),
    -- Claim index: filter unpaused rows first, then order by next_fire.
    INDEX idx_rec_claim (is_paused, next_fire),
    INDEX idx_rec_business_key (business_key),
    INDEX idx_rec_target_class (target_class)
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4
  COLLATE = utf8mb4_unicode_ci;

-- 3b. Archived recurring definitions.
-- Denormalized snapshot written atomically in the same transaction as the DELETE from
-- scheduler_recurring_job. CANCELED rows are explicit cancels (admin command or annotation
-- orphan cleanup); EXHAUSTED rows are cron schedules that yielded no next fire.
-- No FK back to the live table — by construction the live row is gone when this row is written.
CREATE TABLE IF NOT EXISTS scheduler_recurring_job_archive
(
    id                    BINARY(16)                            NOT NULL,
    cron_expr             VARCHAR(64)                           NOT NULL,
    zone_id               VARCHAR(32)                           NOT NULL,
    payload               JSON                                  NOT NULL,
    on_success_payload    JSON                                  NULL,
    on_failure_payload    JSON                                  NULL,
    business_key          VARCHAR(255) COLLATE utf8mb4_bin NULL,
    execution_target      VARCHAR(64) COLLATE utf8mb4_bin NULL,
    created_at            DATETIME(6)                           NOT NULL,
    caller_principal      VARCHAR(255) COLLATE utf8mb4_bin                          NULL,
    archived_at           DATETIME(6)                           NOT NULL,
    archive_reason        ENUM ('CANCELED','EXHAUSTED')         NOT NULL,
    PRIMARY KEY (id),
    INDEX idx_archive_rec_business_key (business_key),
    INDEX idx_archive_rec_archived_at (archived_at)
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4
  COLLATE = utf8mb4_unicode_ci;

-- 4. Main job table — COLD metadata + terminal fields.
-- Live queue state (status, scheduled_time, picked_*, attempts, version, last_error,
-- paused_from_status, updated_at) lives on scheduler_job_queue instead. See
-- "hot/cold queue-state refactor" plan. Immutable job-shape fields are duplicated on
-- scheduler_job_queue for the claim-path DTO — no mutation path writes them in both places.
CREATE TABLE IF NOT EXISTS scheduler_job
(
    row_version INT NOT NULL DEFAULT 0,
    job_id                BINARY(16)      NOT NULL,
    -- Immutable job-shape fields (duplicated on scheduler_job_queue per §duplication rule).
    job_type              ENUM ('SINGLE','RECURRING','BATCH_PARENT','BATCH_CHILD','CHAIN_STEP','WORKFLOW_BRANCH','WORKFLOW_JOIN') NOT NULL,
    priority              INT                                                                                                                 NOT NULL DEFAULT 2,
    max_retries           INT                                                                                                                 NOT NULL DEFAULT 0,
    backoff_policy        ENUM ('NONE','FIXED','EXPONENTIAL')                                                                                 NOT NULL DEFAULT 'NONE',
    backoff_param_ms      INT                                                                                                                 NOT NULL DEFAULT 0,
    timeout_sec           INT                                                                                                                 NOT NULL DEFAULT 0,
    cron_expr             VARCHAR(64)                                                                                                         NOT NULL DEFAULT '',
    zone_id               VARCHAR(32)                                                                                                         NOT NULL DEFAULT 'UTC',
    -- Payload + params (batch-result slot filling is the sole payload mutation after enqueue).
    payload               JSON                                                                                                                NOT NULL,
    params                JSON                                                                                                                NULL,
    -- W3C TraceContext carrier captured at enqueue time; passed to TracingCollector at execution
    -- start so distributed spans are parented to the submitting caller's trace.
    trace_context         JSON                                                                                                                NULL,
    -- Generated column extracting the W3C traceparent header for indexed traceCorrelationId lookups.
    -- TracingCollector SPI contract requires the key 'traceparent' in the flat-map.
    trace_id_extracted    VARCHAR(55) GENERATED ALWAYS AS (JSON_UNQUOTE(JSON_EXTRACT(trace_context, '$.traceparent'))) STORED,
    target_class          VARCHAR(255) GENERATED ALWAYS AS (JSON_UNQUOTE(JSON_EXTRACT(payload, '$.target'))) STORED,
    method_name           VARCHAR(128) GENERATED ALWAYS AS (JSON_UNQUOTE(JSON_EXTRACT(payload, '$.method'))) STORED,
    idempotency_key       VARCHAR(36) COLLATE utf8mb4_bin NOT NULL,
    -- business_key is immutable after enqueue; active-uniqueness owned by
    -- scheduler_business_key_reservation (not a UNIQUE KEY here anymore).
    business_key          VARCHAR(255) COLLATE utf8mb4_bin NULL,
    resource_name         VARCHAR(100) COLLATE utf8mb4_bin NULL,
    -- Immutable routing label: which configured executor pool runs the job. NULL = inherit the
    -- deployment default. Denormalized onto scheduler_job_queue for the claim projection. Reserved
    -- values 'platform'/'virtual' today; stored as a string so future named pools need no migration.
    execution_target      VARCHAR(64) COLLATE utf8mb4_bin NULL,
    on_success_payload    JSON                                                                                                                NULL,
    on_failure_payload    JSON                                                                                                                NULL,
    depends_on            BINARY(16)                                                                                                          NULL,
    superseded_by         BINARY(16)                                                                                                          NULL,
    created_at            DATETIME(6)                                                                                                         NOT NULL,
    -- Captured at creation from jakarta.security.enterprise.SecurityContext when resolvable; null
    -- otherwise. No enforcement performed — downstream consumers read this field for audit or to
    -- build their own authorization layer. See JobSchedulerService Javadoc.
    caller_principal      VARCHAR(255) COLLATE utf8mb4_bin                                                                                                        NULL,
    -- Terminal fields — NULL while live; set exactly once at terminal transition; only
    -- cleared by resetFailedToPending. Archival / deleteDlqOlderThan use terminated_at.
    claim_seq BIGINT NOT NULL DEFAULT 0,
    canceled_claim_seq BIGINT NULL,
    completion_token BINARY(16) NULL,
    terminal_status       ENUM ('SUCCEEDED','FAILED','CANCELED')                                                                              NULL,
    terminal_error        MEDIUMTEXT                                                                                                          NULL,
    total_attempts        INT                                                                                                                 NULL,
    terminated_at         DATETIME(6)                                                                                                         NULL,
    execution_start_time  DATETIME(6)                                                                                                         NULL,
    execution_end_time    DATETIME(6)                                                                                                         NULL,
    execution_duration_ms BIGINT                                                                                                              NULL,
    queue_wait_ms         BIGINT                                                                                                              NULL,
    job_result            JSON                                                                                                                NULL,
    result_type           VARCHAR(100)                                                                                                        NULL,
    -- Recurring-child lineage pointer. Set for child rows spawned by a recurring master; NULL
    -- for all other rows. depends_on is reserved for chain / batch / workflow same-table parent
    -- pointers. Intentionally unconstrained so the lineage id survives master cancellation or
    -- exhaustion and remains resolvable through scheduler_recurring_job_archive.
    recurring_master_id   BINARY(16)                                                                                                          NULL,
    -- Per-row payload-encryption metadata (cleartext by design). encrypted_payload marks whether
    -- this row's protected surfaces are ciphertext; encryption_key_id records the key the
    -- creation-time payload was written under, so a key cannot be retired while a live row still
    -- references it.
    encrypted_payload     BOOLEAN                                                                                                             NOT NULL DEFAULT FALSE,
    encryption_key_id     VARCHAR(256)                                                                                                        NULL,
    PRIMARY KEY (job_id),
    UNIQUE KEY uk_idempotency_key (idempotency_key),
    CONSTRAINT chk_job_priority CHECK (priority BETWEEN 0 AND 4),
    -- Lookup/relationship indexes.
    INDEX idx_job_depends_on (depends_on),
    INDEX idx_job_superseded_by (superseded_by),
    INDEX idx_job_recurring_terminal (recurring_master_id, terminal_status),
    -- Indexed for the key-rotation drain check (SELECT ... WHERE encryption_key_id = ? AND status...).
    INDEX idx_job_encryption_key_id (encryption_key_id),
    -- business_key is observability-only here; uniqueness is in scheduler_business_key_reservation.
    INDEX idx_job_business_key (business_key),
    -- Audit / archival indexes.
    INDEX idx_job_created_at (created_at),
    -- Archival / deleteDlqOlderThan scan (terminal_status, terminated_at).
    INDEX idx_job_terminal (terminal_status, terminated_at)
    -- DROPPED: idx_target_class and idx_method_name were debug-only and added measurable
    -- write amplification on the hot insert path. Operators who need them can apply
    -- ddl/mysql-debug-indexes.sql (optional companion file).
    -- DROPPED (moved to scheduler_job_queue): idx_job_claim_cover, idx_recurring_due,
    -- idx_job_recurring_composite, idx_job_picked_by, idx_job_type.
    -- DROPPED (ownership moved to scheduler_business_key_reservation):
    -- uk_active_business_key, active_business_key generated column.
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4
  COLLATE = utf8mb4_unicode_ci;

-- 4a. Hot authoritative queue state for executable jobs.
-- Row exists iff the job is live (PENDING / RUNNING / PAUSED / WAITING). DELETED at terminal. All
-- claim, pickup, retry, orphan, pause, resume reads and writes target this table. Immutable
-- job-shape fields (job_type, priority, business_key, timeout_sec, max_retries) are
-- denormalized from scheduler_job for single-table claim DTO population — they are set at
-- enqueue and never mutated.
CREATE TABLE IF NOT EXISTS scheduler_job_queue
(
    claim_seq BIGINT NOT NULL DEFAULT 0,
    crash_count INT NOT NULL DEFAULT 0,
    target_missing_since DATETIME(6) NULL,
    job_id             BINARY(16)      NOT NULL,
    status             ENUM ('PENDING','RUNNING','PAUSED','WAITING')                                                                      NOT NULL DEFAULT 'PENDING',
    job_type           ENUM ('SINGLE','RECURRING','BATCH_PARENT','BATCH_CHILD','CHAIN_STEP','WORKFLOW_BRANCH','WORKFLOW_JOIN') NOT NULL,
    priority           INT                                                                                                                 NOT NULL DEFAULT 2,
    scheduled_time     DATETIME(6)                                                                                                         NOT NULL,
    business_key       VARCHAR(255) COLLATE utf8mb4_bin NULL,
    timeout_sec        INT                                                                                                                 NOT NULL DEFAULT 0,
    max_retries        INT                                                                                                                 NOT NULL DEFAULT 0,
    attempts           INT                                                                                                                 NOT NULL DEFAULT 0,
    picked_by          VARCHAR(64) COLLATE utf8mb4_bin NULL,
    picked_at          DATETIME(6)                                                                                                         NULL,
    paused_from_status VARCHAR(20)                                                                                                         NULL,
    last_error         MEDIUMTEXT                                                                                                          NULL,
    version            INT                                                                                                                 NOT NULL DEFAULT 0,
    updated_at         DATETIME(6)                                                                                                         NOT NULL,
    signal_key              VARCHAR(255) COLLATE utf8mb4_bin NULL,
    signal_timeout          DATETIME(3)                                                                                                    NULL,
    signal_payload          MEDIUMTEXT                                                                                                     NULL,
    signal_payload_type     VARCHAR(16)                                                                                                    NULL,
    signal_outcome          VARCHAR(32)                                                                                                    NULL,
    signal_rejection_reason MEDIUMTEXT                                                                                                     NULL,
    signal_delivered_at     DATETIME(3)                                                                                                    NULL,
    signal_delivered_by     VARCHAR(255)                                                                                                   NULL,
    signal_delivery_id      VARCHAR(36)                                                                                                    NULL,
    -- Denormalized from scheduler_job: claim-time routing label read into JobClaimDto.
    execution_target        VARCHAR(64) COLLATE utf8mb4_bin NULL,
    PRIMARY KEY (job_id),
    CONSTRAINT chk_queue_priority CHECK (priority BETWEEN 0 AND 4),
    CONSTRAINT chk_queue_paused_from_status CHECK (paused_from_status IS NULL OR paused_from_status IN ('PENDING','RUNNING','PAUSED')),
    CONSTRAINT fk_job_queue_job FOREIGN KEY (job_id) REFERENCES scheduler_job (job_id) ON DELETE CASCADE,
    -- Executable claim index: filter to due rows first; computed age-boost ordering is sorted
    -- after the index scan.
    INDEX idx_claim_executable (status, job_type, scheduled_time ASC, priority DESC, job_id ASC),
    -- Priority order for unboosted claims; keep the due-time index for selective scans.
    INDEX idx_claim_pending_priority (status, job_type, priority DESC, scheduled_time ASC, job_id ASC),
    -- Orphan scan: status='RUNNING' AND picked_at < :cutoff AND picked_by NOT IN (alive).
    INDEX idx_queue_orphan (status, picked_at, picked_by),
    INDEX idx_signal_key_status (signal_key, status),
    INDEX idx_signal_timeout_status (status, signal_timeout),
    INDEX idx_signal_delivery_id (signal_delivery_id)
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4
  COLLATE = utf8mb4_unicode_ci;

-- 4b. Business-key active-uniqueness reservation table.
-- Authoritative ownership lookup for active business keys across both the executable queue
-- (owner_table='QUEUE') and recurring masters (owner_table='RECURRING'). INSERTed in the
-- same transaction as the live-row insert; DELETEd in the same transaction as the terminal
-- hot DELETE or recurring cancel. A running cancel keeps the row as a hold until the body ends.
-- The unique key on business_key serializes concurrent enqueues — a duplicate insert triggers a
-- unique violation translated to the existing DuplicateBusinessKey error path, replacing the
-- race-prone UNION SELECT check.
CREATE TABLE IF NOT EXISTS scheduler_business_key_reservation
(
    business_key VARCHAR(255) COLLATE utf8mb4_bin NOT NULL,
    owner_job_id BINARY(16)                   NOT NULL,
    owner_table  ENUM ('QUEUE','RECURRING')   NOT NULL,
    reserved_at  DATETIME(6)                  NOT NULL,
    held_until     DATETIME(6) NULL,
    held_by_node   VARCHAR(64) COLLATE utf8mb4_bin NULL,
    held_claim_seq BIGINT NULL,
    PRIMARY KEY (business_key),
    INDEX idx_bk_owner (owner_job_id),
    INDEX idx_bk_held_until (held_until)
    -- owner_job_id is polymorphic across scheduler_job (QUEUE owner) and
    -- scheduler_recurring_job (RECURRING owner); the FK is dropped at the application layer
    -- because no single parent table exists. Running cancellation may keep a hold until the body
    -- ends; other cancel paths delete it.
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4
  COLLATE = utf8mb4_unicode_ci;

-- 5. Job tags (composite PK)
CREATE TABLE IF NOT EXISTS scheduler_job_tag
(
    job_id BINARY(16)      NOT NULL,
    tag    VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
    PRIMARY KEY (job_id, tag),
    INDEX idx_job_tag_tag_job (tag, job_id)
    -- No fk_job_tag_job. job_id is polymorphic (executable jobs → scheduler_job, recurring
    -- masters → scheduler_recurring_job). Cancel paths DELETE associated tag rows explicitly;
    -- the @Recurring registration path writes tags whose job_id refers to
    -- scheduler_recurring_job, which would violate any single-FK constraint.
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4
  COLLATE = utf8mb4_unicode_ci;

-- Fixed buckets used by the MySQL tag writers and terminal archive.
CREATE TABLE IF NOT EXISTS scheduler_job_tag_guard
(
    bucket_id SMALLINT UNSIGNED NOT NULL,
    PRIMARY KEY (bucket_id)
) ENGINE = InnoDB;

-- Seed 16^4 rows without a recursive query or server-local recursion settings.
INSERT IGNORE INTO scheduler_job_tag_guard (bucket_id)
SELECT a.n * 4096 + b.n * 256 + c.n * 16 + d.n
FROM (SELECT 0 AS n UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3
      UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7
      UNION ALL SELECT 8 UNION ALL SELECT 9 UNION ALL SELECT 10 UNION ALL SELECT 11
      UNION ALL SELECT 12 UNION ALL SELECT 13 UNION ALL SELECT 14 UNION ALL SELECT 15) a
CROSS JOIN (SELECT 0 AS n UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3
      UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7
      UNION ALL SELECT 8 UNION ALL SELECT 9 UNION ALL SELECT 10 UNION ALL SELECT 11
      UNION ALL SELECT 12 UNION ALL SELECT 13 UNION ALL SELECT 14 UNION ALL SELECT 15) b
CROSS JOIN (SELECT 0 AS n UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3
      UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7
      UNION ALL SELECT 8 UNION ALL SELECT 9 UNION ALL SELECT 10 UNION ALL SELECT 11
      UNION ALL SELECT 12 UNION ALL SELECT 13 UNION ALL SELECT 14 UNION ALL SELECT 15) c
CROSS JOIN (SELECT 0 AS n UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3
      UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7
      UNION ALL SELECT 8 UNION ALL SELECT 9 UNION ALL SELECT 10 UNION ALL SELECT 11
      UNION ALL SELECT 12 UNION ALL SELECT 13 UNION ALL SELECT 14 UNION ALL SELECT 15) d;

-- 6. Batch progress
CREATE TABLE IF NOT EXISTS scheduler_batch
(
    batch_id             BINARY(16)      NOT NULL,
    total_items          INT             NOT NULL DEFAULT 0,
    completed_items      INT             NOT NULL DEFAULT 0,
    failed_items         INT             NOT NULL DEFAULT 0,
    child_run_time_ms    BIGINT NOT NULL DEFAULT 0,
    completion_processed TINYINT(1)      NOT NULL DEFAULT 0,
    version              INT             NOT NULL DEFAULT 0,
    progress_hook        JSON            NULL,
    reducer JSON NULL,
    fold_claimed_at DATETIME(3) NULL,
    partition_set_id BINARY(16) NULL,
    generation INT NULL,
    INDEX idx_batch_partition_set (partition_set_id),
    PRIMARY KEY (batch_id),
    CONSTRAINT fk_batch_job FOREIGN KEY (batch_id) REFERENCES scheduler_job (job_id) ON DELETE CASCADE
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4
  COLLATE = utf8mb4_unicode_ci;

-- 7. Batch performance metrics
CREATE TABLE IF NOT EXISTS scheduler_batch_metrics
(
    batch_id           BINARY(16)      NOT NULL,
    total_duration_ms  BIGINT          NULL,
    child_execution_ms BIGINT          NULL,
    overhead_ms        BIGINT          NULL,
    child_count        INT             NOT NULL DEFAULT 0,
    success_count      INT             NOT NULL DEFAULT 0,
    failure_count      INT             NOT NULL DEFAULT 0,
    started_at         DATETIME(6)     NULL,
    completed_at       DATETIME(6)     NULL,
    version            INT             NOT NULL DEFAULT 0,
    PRIMARY KEY (batch_id),
    CONSTRAINT fk_batch_metrics_job FOREIGN KEY (batch_id) REFERENCES scheduler_job (job_id) ON DELETE CASCADE
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4
  COLLATE = utf8mb4_unicode_ci;

-- Proof of an owned guarded failure, retained with the live scheduler job.
CREATE TABLE IF NOT EXISTS scheduler_job_completion_receipt
(
    job_id BINARY(16) NOT NULL,
    completion_token BINARY(16) NOT NULL,
    claim_seq BIGINT NOT NULL,
    terminal_status VARCHAR(16) NOT NULL,
    CONSTRAINT pk_job_completion_receipt PRIMARY KEY (job_id, completion_token),
    CONSTRAINT fk_completion_receipt_job FOREIGN KEY (job_id)
        REFERENCES scheduler_job (job_id) ON DELETE CASCADE
) ENGINE = InnoDB;

-- 8. Execution history
CREATE TABLE IF NOT EXISTS scheduler_job_execution
(
    id            BINARY(16)      NOT NULL,
    job_id        BINARY(16)                                       NOT NULL,
    attempt       INT                                              NOT NULL,
    node_id       VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
    started_at    DATETIME(6)                                      NOT NULL,
    ended_at      DATETIME(6)                                      NULL,
    claim_seq     BIGINT NULL,
    cancel_accepted_at DATETIME(6) NULL,
    status        ENUM ('RUNNING','SUCCEEDED','FAILED','CANCELED') NOT NULL DEFAULT 'RUNNING',
    error_message MEDIUMTEXT                                       NULL,
    error_class   VARCHAR(255)                                     NULL,
    duration_ms   BIGINT                                           NULL,
    PRIMARY KEY (id),
    INDEX idx_job_execution_job (job_id),
    UNIQUE INDEX uq_execution_job_claim (job_id, claim_seq),
    INDEX idx_job_execution_node (node_id, started_at),
    INDEX idx_job_execution_status (status, started_at),
    CONSTRAINT fk_execution_job FOREIGN KEY (job_id) REFERENCES scheduler_job (job_id) ON DELETE CASCADE
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4
  COLLATE = utf8mb4_unicode_ci;

-- 9. Per-job logs
CREATE TABLE IF NOT EXISTS scheduler_job_log
(
    log_id  BINARY(16)      NOT NULL,
    job_id  BINARY(16)                                   NOT NULL,
    ts      DATETIME(6)                                  NOT NULL,
    level   ENUM ('TRACE','DEBUG','INFO','WARN','ERROR') NOT NULL,
    message LONGTEXT                                     NOT NULL,
    mdc     JSON                                         NULL,
    encrypted_message BOOLEAN NOT NULL DEFAULT FALSE,
    message_key_id VARCHAR(256) NULL,
    encrypted_mdc BOOLEAN NOT NULL DEFAULT FALSE,
    mdc_key_id VARCHAR(256) NULL,
    PRIMARY KEY (log_id),
    INDEX idx_joblog_job_ts (job_id, ts),
    INDEX idx_joblog_ts (ts),
    INDEX idx_joblog_message_key_id (message_key_id),
    INDEX idx_joblog_mdc_key_id (mdc_key_id),
    CONSTRAINT fk_log_job FOREIGN KEY (job_id) REFERENCES scheduler_job (job_id) ON DELETE CASCADE
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4
  COLLATE = utf8mb4_unicode_ci;

-- 10. Archived jobs
CREATE TABLE IF NOT EXISTS scheduler_job_archive
(
    archive_id              BINARY(16)      NOT NULL,
    original_job_id         BINARY(16)                                                                                                          NOT NULL,
    final_status            ENUM ('SUCCEEDED','FAILED','CANCELED')                                                                                 NOT NULL,
    job_type                ENUM ('SINGLE','RECURRING','BATCH_PARENT','BATCH_CHILD','CHAIN_STEP','WORKFLOW_BRANCH','WORKFLOW_JOIN') NOT NULL,
    priority                INT                                                                                                                 NOT NULL,
    total_attempts          INT                                                                                                                 NOT NULL DEFAULT 0,
    max_retries             INT                                                                                                                 NOT NULL,
    backoff_policy          ENUM ('NONE','FIXED','EXPONENTIAL')                                                                                 NOT NULL,
    backoff_param_ms        INT                                                                                                                 NOT NULL DEFAULT 0,
    timeout_sec             INT                                                                                                                 NOT NULL DEFAULT 0,
    target_class            VARCHAR(255)                                                                                                        NULL,
    method_name             VARCHAR(128)                                                                                                        NULL,
    business_key            VARCHAR(255) COLLATE utf8mb4_bin NULL,
    cron_expr               VARCHAR(64)                                                                                                         NULL,
    zone_id                 VARCHAR(32)                                                                                                         NULL,
    original_scheduled_time DATETIME(6)                                                                                                         NOT NULL,
    original_created_at     DATETIME(6)                                                                                                         NOT NULL,
    first_execution_time    DATETIME(6)                                                                                                         NULL,
    completion_time         DATETIME(6)                                                                                                         NULL,
    total_execution_time_ms BIGINT                                                                                                              NULL,
    queue_wait_ms           BIGINT                                                                                                              NULL,
    archived_at             DATETIME(6)                                                                                                         NOT NULL,
    archived_by             VARCHAR(64) COLLATE utf8mb4_bin NULL,
    archive_reason          VARCHAR(128)                                                                                                        NULL,
    job_result              JSON                                                                                                                NULL,
    result_type             VARCHAR(100)                                                                                                        NULL,
    final_error             MEDIUMTEXT                                                                                                          NULL,
    payload_summary         MEDIUMTEXT                                                                                                          NULL,
    depended_on             BINARY(16)                                                                                                          NULL,
    superseded_by           BINARY(16)                                                                                                          NULL,
    tags                    MEDIUMTEXT COLLATE utf8mb4_bin NULL,
    properties              JSON                                                                                                                NULL,
    extension_state         JSON                                                                                                                NULL,
    PRIMARY KEY (archive_id),
    CONSTRAINT chk_archive_priority CHECK (priority BETWEEN 0 AND 4),
    INDEX idx_archive_original_id (original_job_id),
    INDEX idx_archive_status (final_status),
    INDEX idx_archive_created_range (original_created_at),
    INDEX idx_archive_completed_range (completion_time),
    INDEX idx_archive_archived_at (archived_at),
    INDEX idx_archive_target_class (target_class),
    INDEX idx_archive_business_key (business_key),
    INDEX idx_archive_job_type (job_type),
    INDEX idx_archive_priority (priority)
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4
  COLLATE = utf8mb4_unicode_ci;

-- 11. Workflow conditions
CREATE TABLE IF NOT EXISTS scheduler_workflow_condition
(
    id                   BINARY(16)      NOT NULL,
    parent_job_id        BINARY(16)      NOT NULL,
    child_job_id         BINARY(16)      NOT NULL,
    condition_type       VARCHAR(32)     NOT NULL,
    condition_expression MEDIUMTEXT      NULL,
    condition_priority   INT             NOT NULL DEFAULT 0,
    definition_order     INT             NOT NULL DEFAULT 0,
    created_at           DATETIME(6)     NOT NULL,
    PRIMARY KEY (id),
    INDEX idx_workflow_parent (parent_job_id),
    INDEX idx_workflow_child (child_job_id),
    INDEX idx_workflow_priority (parent_job_id, condition_priority),
    INDEX idx_workflow_evaluation_order (parent_job_id, condition_priority, definition_order),
    CONSTRAINT fk_workflow_parent FOREIGN KEY (parent_job_id) REFERENCES scheduler_job (job_id) ON DELETE CASCADE,
    CONSTRAINT fk_workflow_child FOREIGN KEY (child_job_id) REFERENCES scheduler_job (job_id) ON DELETE CASCADE,
    CONSTRAINT chk_condition_type CHECK (condition_type IN
                                         ('SUCCESS', 'FAILURE', 'CUSTOM', 'RESULT_VALUE',
                                          'BATCH_SUCCESS', 'BATCH_FAILURE', 'BATCH_SUCCESS_RATE',
                                          'BATCH_FAILURE_COUNT', 'BATCH_CUSTOM'))
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4
  COLLATE = utf8mb4_unicode_ci;

-- 12. Active resource permits
CREATE TABLE IF NOT EXISTS scheduler_resource_permit
(
    id            BINARY(16)      NOT NULL,
    resource_name VARCHAR(100) COLLATE utf8mb4_bin NOT NULL,
    job_id        BINARY(16)      NOT NULL,
    node_id       VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
    acquired_at   DATETIME(6)     NOT NULL,
    PRIMARY KEY (id),
    INDEX idx_resource_permit_resource (resource_name),
    INDEX idx_resource_permit_job (job_id),
    CONSTRAINT fk_resource_permit_job FOREIGN KEY (job_id) REFERENCES scheduler_job (job_id) ON DELETE CASCADE
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4
  COLLATE = utf8mb4_unicode_ci;

-- 13. Per-job extension properties (write-once indexed scalars; plaintext by design — no secrets)
CREATE TABLE IF NOT EXISTS scheduler_job_properties
(
    job_id       BINARY(16)    NOT NULL,
    property_key VARCHAR(255) COLLATE utf8mb4_bin  NOT NULL,
    value        VARCHAR(1024) COLLATE utf8mb4_bin NULL,
    PRIMARY KEY (job_id, property_key),
    INDEX idx_property_kv (property_key, value(255)),
    CONSTRAINT fk_job_properties_job FOREIGN KEY (job_id) REFERENCES scheduler_job (job_id) ON DELETE CASCADE
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4
  COLLATE = utf8mb4_unicode_ci;

-- 14. Per-job extension state (mutable per-namespace blobs with per-row CAS; encrypted at rest when
-- payload encryption is configured — state holds ciphertext, encrypted_state/encryption_key_id
-- mirror the scheduler_job payload-encryption metadata columns)
CREATE TABLE IF NOT EXISTS scheduler_job_extension_state
(
    job_id            BINARY(16)   NOT NULL,
    namespace         VARCHAR(64) COLLATE utf8mb4_bin  NOT NULL,
    state             MEDIUMTEXT   NOT NULL,
    encrypted_state   BOOLEAN      NOT NULL DEFAULT FALSE,
    encryption_key_id VARCHAR(256) NULL,
    version           INT          NOT NULL DEFAULT 0,
    updated_at        DATETIME(6)  NOT NULL,
    PRIMARY KEY (job_id, namespace),
    INDEX idx_extension_state_key_id (encryption_key_id),
    CONSTRAINT fk_job_extension_state_job FOREIGN KEY (job_id) REFERENCES scheduler_job (job_id) ON DELETE CASCADE
) ENGINE = InnoDB
  DEFAULT CHARSET = utf8mb4
  COLLATE = utf8mb4_unicode_ci;

-- Permanent idempotency tombstones; deliberately independent of retained job history.
CREATE TABLE IF NOT EXISTS scheduler_idempotency_key (
    idempotency_key VARCHAR(36) COLLATE utf8mb4_bin NOT NULL,
    original_job_id BINARY(16) NOT NULL,
    reserved_at DATETIME(6) NOT NULL,
    CONSTRAINT pk_scheduler_idempotency PRIMARY KEY (idempotency_key)
);

-- Durable terminal event outbox
CREATE TABLE IF NOT EXISTS scheduler_event_outbox
(
    event_id BINARY(16) NOT NULL,
    event_type VARCHAR(32) NOT NULL,
    job_id BINARY(16) NOT NULL,
    business_key VARCHAR(255) COLLATE utf8mb4_bin NULL,
    recurring_master_id BINARY(16) NULL,
    job_type VARCHAR(32) NULL,
    priority VARCHAR(16) NULL,
    node_id VARCHAR(64) COLLATE utf8mb4_bin NULL,
    event_ts DATETIME(6) NOT NULL,
    execution_time_ms BIGINT NULL,
    error_message MEDIUMTEXT NULL,
    retry_attempt INT NOT NULL,
    created_at DATETIME(6) NOT NULL,
    PRIMARY KEY (event_id),
    INDEX idx_event_outbox_created (created_at, event_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS scheduler_partition_set (
    set_id BINARY(16) NOT NULL,
    set_key VARCHAR(36) COLLATE utf8mb4_bin NOT NULL,
    name VARCHAR(255) NOT NULL,
    partition_count INT NOT NULL,
    latest_generation INT NOT NULL,
    latest_batch_id BINARY(16) NOT NULL,
    sealed_generation INT DEFAULT 0 NOT NULL,
    generation_started_at DATETIME(3) NOT NULL,
    owner_principal VARCHAR(255) NULL,
    version INT DEFAULT 0 NOT NULL,
    created_at DATETIME(3) NOT NULL,
    updated_at DATETIME(3) NOT NULL,
    CONSTRAINT pk_scheduler_partition_set PRIMARY KEY (set_id),
    CONSTRAINT uq_partition_set_key UNIQUE (set_key)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS scheduler_partition (
    set_id BINARY(16) NOT NULL,
    partition_index INT NOT NULL,
    range_from BIGINT NOT NULL,
    range_to BIGINT NOT NULL,
    generation INT NOT NULL,
    child_job_id BINARY(16) NOT NULL,
    outcome VARCHAR(20) NULL,
    last_error LONGTEXT NULL,
    checkpoint_json LONGTEXT NULL,
    INDEX idx_partition_child (child_job_id),
    CONSTRAINT pk_scheduler_partition PRIMARY KEY (set_id, partition_index),
    CONSTRAINT fk_partition_set FOREIGN KEY (set_id) REFERENCES scheduler_partition_set (set_id) ON DELETE CASCADE
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;

-- Resource waiters deliberately have no foreign key: preserve park/terminal lock order.
CREATE TABLE IF NOT EXISTS scheduler_resource_waiter
(
    job_id        BINARY(16) NOT NULL,
    resource_name VARCHAR(100) COLLATE utf8mb4_bin NOT NULL,
    priority      INT NOT NULL,
    wait_since    DATETIME(6) NOT NULL,
    lease_until   DATETIME(6) NOT NULL,
    PRIMARY KEY (job_id),
    INDEX idx_resource_waiter_order (resource_name, priority DESC, wait_since ASC, job_id ASC)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS ratchet_upgrade_check (
    check_name VARCHAR(64) PRIMARY KEY,
    completed INTEGER NOT NULL
);

INSERT INTO ratchet_upgrade_check (check_name, completed) VALUES ('strip-stored-keys-v1', 0) ON DUPLICATE KEY UPDATE completed = completed;

INSERT INTO ratchet_upgrade_check (check_name, completed) VALUES ('normalize-job-tags-v2', 1) ON DUPLICATE KEY UPDATE completed = completed;
