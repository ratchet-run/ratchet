-- A job can have any number of tags, so the archive needs more than 512 characters for them.
-- PostgreSQL only changes the catalog here. It does not rewrite the table.
ALTER TABLE scheduler_job_archive ALTER COLUMN tags TYPE TEXT;
