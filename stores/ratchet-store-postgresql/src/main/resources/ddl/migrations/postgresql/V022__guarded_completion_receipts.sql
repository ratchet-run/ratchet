-- Retain guarded failure proof with the live scheduler job.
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
