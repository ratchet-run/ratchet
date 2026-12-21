-- A job can have any number of tags, so the archive needs more than 512 characters for them.
-- This copies the table. Reads continue, but writes to the archive wait until the copy is done.
ALTER TABLE scheduler_job_archive
  MODIFY tags MEDIUMTEXT COLLATE utf8mb4_bin NULL;
