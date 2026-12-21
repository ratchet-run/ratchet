-- A job can have any number of tags, so the archive needs more than 512 characters for them.
-- SQL Server rewrites every archive row in one transaction, and the table is locked until it ends.
ALTER TABLE scheduler_job_archive
    ALTER COLUMN tags NVARCHAR(MAX) COLLATE Latin1_General_100_BIN2 NULL;
