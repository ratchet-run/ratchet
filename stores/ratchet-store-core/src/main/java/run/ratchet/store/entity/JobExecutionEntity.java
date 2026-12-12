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
package run.ratchet.store.entity;

import jakarta.persistence.Cacheable;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EntityListeners;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import run.ratchet.store.id.UuidV7EntityListener;

/**
 * Single execution attempt of a job, providing an audit trail for debugging and performance
 * analysis.
 *
 * <p>Execution outcomes can change through native SQL, so shared JPA caches must not retain this
 * entity.
 *
 * @see JobEntity for the parent job
 */
@Entity
@Cacheable(false)
@Table(
    name = "scheduler_job_execution",
    indexes = {
      @Index(name = "idx_job_execution_job", columnList = "job_id"),
      @Index(name = "idx_job_execution_node", columnList = "node_id, started_at"),
      @Index(name = "idx_job_execution_status", columnList = "status, started_at")
    })
@EntityListeners(UuidV7EntityListener.class)
public class JobExecutionEntity implements UuidV7EntityListener.UuidV7Assignable {

  /** Explanation recorded when orphan recovery closes a lost attempt. */
  public static final String ORPHAN_RECOVERY_ERROR_MESSAGE =
      "The node running this attempt stopped before it finished; orphan recovery took the job"
          + " back.";

  /** Explanation recorded when shutdown releases an unfinished attempt. */
  public static final String SHUTDOWN_RELEASE_ERROR_MESSAGE =
      "The node running this attempt shut down before it finished; the job was released to run"
          + " again.";

  /** Explanation recorded when an attempt finishes successfully after its job left RUNNING. */
  public static final String RESULT_DISCARDED_ERROR_MESSAGE =
      "The attempt finished after its job was released, timed out or cancelled; its result was"
          + " discarded.";

  /**
   * Explanation recorded when the stale-execution cleanup closes an attempt that never recorded its
   * outcome.
   */
  public static final String STALE_EXECUTION_ERROR_MESSAGE =
      "This attempt never recorded its outcome before its job moved on, so a cleanup scan closed"
          + " it; the outcome is unknown.";

  @Id private UUID id;

  @Column(name = "job_id", nullable = false, updatable = false)
  private UUID jobId;

  @Column(name = "attempt", nullable = false)
  private int attempt;

  @Column(name = "node_id", nullable = false, length = 64)
  private String nodeId;

  @Column(name = "started_at", nullable = false)
  private Instant startedAt;

  @Column(name = "ended_at")
  private Instant endedAt;

  @Enumerated(EnumType.STRING)
  @Column(name = "status", nullable = false)
  private ExecutionStatus status = ExecutionStatus.RUNNING;

  @Column(name = "error_message", columnDefinition = "TEXT")
  private String errorMessage;

  @Column(name = "error_class")
  private String errorClass;

  @Column(name = "duration_ms")
  private Long durationMs;

  public static JobExecutionEntity start(UUID jobId, int attempt, String nodeId) {
    JobExecutionEntity entity = new JobExecutionEntity();
    entity.setJobId(jobId);
    entity.setAttempt(attempt);
    entity.setNodeId(nodeId);
    entity.setStartedAt(Instant.now());
    entity.setStatus(ExecutionStatus.RUNNING);
    return entity;
  }

  public UUID getId() {
    return id;
  }

  public void setId(UUID id) {
    this.id = id;
  }

  public UUID getJobId() {
    return jobId;
  }

  public void setJobId(UUID jobId) {
    this.jobId = jobId;
  }

  public int getAttempt() {
    return attempt;
  }

  public void setAttempt(int attempt) {
    this.attempt = attempt;
  }

  public String getNodeId() {
    return nodeId;
  }

  public void setNodeId(String nodeId) {
    this.nodeId = nodeId;
  }

  public Instant getStartedAt() {
    return startedAt;
  }

  public void setStartedAt(Instant startedAt) {
    this.startedAt = startedAt;
  }

  public Instant getEndedAt() {
    return endedAt;
  }

  public void setEndedAt(Instant endedAt) {
    this.endedAt = endedAt;
  }

  public ExecutionStatus getStatus() {
    return status;
  }

  public void setStatus(ExecutionStatus status) {
    this.status = status;
  }

  public String getErrorMessage() {
    return errorMessage;
  }

  public void setErrorMessage(String errorMessage) {
    this.errorMessage = errorMessage;
  }

  public String getErrorClass() {
    return errorClass;
  }

  public void setErrorClass(String errorClass) {
    this.errorClass = errorClass;
  }

  public Long getDurationMs() {
    return durationMs;
  }

  public void setDurationMs(Long durationMs) {
    this.durationMs = durationMs;
  }

  public void markSucceeded() {
    markSucceeded(Instant.now());
  }

  public void markSucceeded(Instant endedAt) {
    this.endedAt = endedAt;
    this.status = ExecutionStatus.SUCCEEDED;
    this.durationMs = durationSinceStart(endedAt);
  }

  public void markFailed(String errorClass, String sanitizedMessage) {
    markFailed(errorClass, sanitizedMessage, Instant.now());
  }

  public void markFailed(String errorClass, String sanitizedMessage, Instant endedAt) {
    this.endedAt = endedAt;
    this.status = ExecutionStatus.FAILED;
    this.durationMs = durationSinceStart(endedAt);
    this.errorClass = errorClass;
    if (sanitizedMessage != null && sanitizedMessage.length() > 65535) {
      sanitizedMessage = sanitizedMessage.substring(0, 65532) + "...";
    }
    this.errorMessage = sanitizedMessage;
  }

  public void markCanceled() {
    markCanceled(Instant.now());
  }

  public void markCanceled(Instant endedAt) {
    this.endedAt = endedAt;
    this.status = ExecutionStatus.CANCELED;
    this.durationMs = durationSinceStart(endedAt);
    this.errorMessage = "Job was canceled during execution - result discarded";
  }

  private long durationSinceStart(Instant endedAt) {
    if (startedAt == null) {
      throw new IllegalStateException("Execution start time is not set");
    }
    return endedAt.toEpochMilli() - startedAt.toEpochMilli();
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    JobExecutionEntity that = (JobExecutionEntity) o;
    return Objects.equals(id, that.id);
  }

  @Override
  public int hashCode() {
    return Objects.hashCode(id);
  }

  public enum ExecutionStatus {
    RUNNING,
    SUCCEEDED,
    FAILED,
    CANCELED
  }
}
