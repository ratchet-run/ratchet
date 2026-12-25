/*
 * Copyright 2026 Ratchet Contributors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package run.ratchet.tck.store.clocked;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import run.ratchet.store.entity.JobExecutionEntity;
import run.ratchet.store.entity.JobLogEntity;
import run.ratchet.store.spi.JobAuditStore;

/** Routes CDI audit injection to the clocked fixture that owns the job and its history. */
public class ClockedAuditStore implements JobAuditStore {
  private final InMemoryJobStore jobs;

  public ClockedAuditStore(InMemoryJobStore jobs) {
    this.jobs = jobs;
  }

  @Override
  public JobExecutionEntity saveExecution(JobExecutionEntity execution) {
    return jobs.saveExecution(execution);
  }

  @Override
  public List<JobExecutionEntity> findExecutionsByJobId(UUID jobId, int limit, int offset) {
    return jobs.findExecutionsByJobId(jobId, limit, offset);
  }

  @Override
  public Optional<JobExecutionEntity> findLatestExecution(UUID jobId) {
    return jobs.findLatestExecution(jobId);
  }

  @Override
  public int countExecutionAttempts(UUID jobId) {
    return jobs.countExecutionAttempts(jobId);
  }

  @Override
  public int appendLogs(List<JobLogEntity> logs) {
    return jobs.appendLogs(logs);
  }

  @Override
  public List<JobLogEntity> findLogsByJobId(UUID jobId, int limit, int offset) {
    return jobs.findLogsByJobId(jobId, limit, offset);
  }

  @Override
  public int purgeLogsOlderThan(Instant cutoff) {
    return jobs.purgeLogsOlderThan(cutoff);
  }
}
