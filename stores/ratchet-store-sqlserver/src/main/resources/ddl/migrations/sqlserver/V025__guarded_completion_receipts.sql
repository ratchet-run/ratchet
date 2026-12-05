-- ratchet:single-statement
-- Retain guarded failure proof with the live scheduler job.
IF OBJECT_ID('scheduler_job_completion_receipt', 'U') IS NULL
BEGIN
    CREATE TABLE scheduler_job_completion_receipt
    (
        job_id BINARY(16) NOT NULL,
        completion_token BINARY(16) NOT NULL,
        claim_seq BIGINT NOT NULL,
        terminal_status VARCHAR(16) NOT NULL,
        CONSTRAINT pk_job_completion_receipt PRIMARY KEY (job_id, completion_token),
        CONSTRAINT fk_completion_receipt_job FOREIGN KEY (job_id)
            REFERENCES scheduler_job (job_id) ON DELETE CASCADE
    );
END;
