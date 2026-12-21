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

import jakarta.persistence.CollectionTable;
import jakarta.persistence.Column;
import jakarta.persistence.Convert;
import jakarta.persistence.ElementCollection;
import jakarta.persistence.Entity;
import jakarta.persistence.EntityListeners;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.FetchType;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.PrePersist;
import jakarta.persistence.PreUpdate;
import jakarta.persistence.Table;
import jakarta.persistence.Transient;
import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobStatus;
import run.ratchet.api.JobType;
import run.ratchet.api.KeyRule;
import run.ratchet.store.converter.JobPayloadConverter;
import run.ratchet.store.converter.JobPriorityConverter;
import run.ratchet.store.converter.JsonMapColumns;
import run.ratchet.store.id.UuidV7EntityListener;
import run.ratchet.store.spi.JobRetryStore;
import run.ratchet.store.spi.RecurringJobStore;

/** Persisted record of a scheduled task. @see JobStatus @see JobExecutionType */
@Entity
@Table(name = "scheduler_job")
@EntityListeners(UuidV7EntityListener.class)
public class JobEntity implements UuidV7EntityListener.UuidV7Assignable {

  @Id
  @Column(name = "job_id")
  private UUID id;

  @Transient private boolean metadataOnly;

  // Live queue state is hydrated by native store projections from scheduler_job_queue. It must
  // remain a POJO carrier so lifecycle code can use it, but is not a scheduler_job JPA column.
  @Transient private JobStatus status = JobStatus.PENDING;

  @Transient private JobStatus pausedFromStatus;

  @Transient private Instant scheduledTime;

  @Enumerated(EnumType.STRING)
  @Column(name = "job_type", nullable = false, length = 16)
  private JobExecutionType jobType;

  @Convert(converter = JobPriorityConverter.class)
  @Column(nullable = false)
  private JobPriority priority = JobPriority.NORMAL;

  @Transient private int attempts = 0;

  @Column(name = "max_retries", nullable = false)
  private int maxRetries = 0;

  @Enumerated(EnumType.STRING)
  @Column(name = "backoff_policy", nullable = false, length = 16)
  private BackoffPolicy backoffPolicy = BackoffPolicy.NONE;

  @Column(name = "backoff_param_ms", nullable = false)
  private int backoffParamMs = 0;

  @Column(name = "timeout_sec", nullable = false)
  private int timeoutSec = 0;

  @Column(name = "cron_expr", length = 64, nullable = false)
  private String cronExpr = "";

  @Column(name = "zone_id", length = 32, nullable = false)
  private String zoneId = "UTC";

  // scheduler_job does not carry a next_fire column — that anchor lives on
  // scheduler_recurring_job. The field stays as a transient carrier for the authorization-policy
  // gate, which inspects next_fire on the transient recurring entity it builds for the type-aware
  // policy check.
  @jakarta.persistence.Transient private Instant nextFire;

  @Convert(converter = JobPayloadConverter.class)
  @Column(nullable = false)
  private JobPayload payload;

  // JSON String is the persistent state; the setter writes it so JPA dirty checking sees changes.
  @Column(name = "params")
  private String params;

  // Read cache and the JSON it represents, including provider-loaded changes.
  @Transient private Map<String, String> paramsMap;

  @Transient private String paramsMapJson;

  // JSON String is the persistent state; the setter writes it so JPA dirty checking sees changes.
  @Column(name = "trace_context")
  private String traceContext;

  // Read cache and the JSON it represents, including provider-loaded changes.
  @Transient private Map<String, String> traceContextMap;

  @Transient private String traceContextMapJson;

  // Per-row encryption metadata. encryptedPayload records whether this row's protected surfaces are
  // stored as ciphertext (the global switch OR the job's withEncryptedPayload() opt-in); read paths
  // and integrity tooling use it. encryptionKeyId records the key the creation-time payload was
  // written under, so a key cannot be retired until an indexed query confirms no live row still
  // references it. Both are cleartext by design — the key id is not secret.
  @Column(name = "encrypted_payload", nullable = false)
  private boolean encryptedPayload = false;

  @Column(name = "encryption_key_id", length = 256)
  private String encryptionKeyId;

  // target_class and method_name are populated outside JPA so they remain queryable for
  // dashboards without round-tripping the JobPayload converter. Store implementations must
  // populate these columns through a DDL-level generated column or a native INSERT path —
  // a JPA-only insert that respects these annotations would leave the columns NULL and
  // break idx_target_class / idx_method_name.
  @Column(name = "target_class", insertable = false, updatable = false)
  private String targetClass;

  @Column(name = "method_name", insertable = false, updatable = false)
  private String methodName;

  @Column(name = "idempotency_key", nullable = false, unique = true, length = 36)
  private String idempotencyKey;

  @Column(name = "business_key")
  private String businessKey;

  @ElementCollection(fetch = FetchType.LAZY)
  @CollectionTable(
      name = "scheduler_job_tag",
      joinColumns = @JoinColumn(name = "job_id"),
      indexes = @Index(name = "idx_job_tag_tag_job", columnList = "tag, job_id"))
  @Column(name = "tag", length = 64)
  private List<String> tags;

  @Column(name = "resource_name", length = 100)
  private String resourceName;

  // Immutable routing label set at enqueue: which configured executor pool runs the job.
  // null = inherit the deployment default. Denormalized onto scheduler_job_queue so the claim
  // projection can route without loading the full row. Reserved values "platform"/"virtual"
  // today; stored as a string so future named pools need no migration.
  @Column(name = "execution_target", length = 64)
  private String executionTarget;

  @Convert(converter = JobPayloadConverter.class)
  @Column(name = "on_success_payload")
  private JobPayload onSuccessPayload;

  @Convert(converter = JobPayloadConverter.class)
  @Column(name = "on_failure_payload")
  private JobPayload onFailurePayload;

  @Column(name = "depends_on")
  private UUID dependsOn;

  @Column(name = "superseded_by")
  private UUID supersededBy;

  /**
   * Durable lineage reference set on child rows spawned by a recurring master. The value
   * intentionally survives master cancellation or exhaustion and remains resolvable through {@link
   * RecurringJobStore#findArchivedRecurring(UUID)} after the live master ends.
   */
  @Column(name = "recurring_master_id")
  private UUID recurringMasterId;

  @Transient private String pickedBy;

  @Transient private Instant pickedAt;

  @Transient private String lastError;

  @Column(name = "created_at", updatable = false)
  private Instant createdAt;

  @Column(name = "caller_principal", updatable = false, length = 255)
  private String callerPrincipal;

  @Transient private Instant updatedAt;

  @Column(name = "execution_start_time")
  private Instant executionStartTime;

  @Column(name = "execution_end_time")
  private Instant executionEndTime;

  @Column(name = "execution_duration_ms")
  private Long executionDurationMs;

  @Column(name = "queue_wait_ms")
  private Long queueWaitMs;

  @Column(name = "job_result")
  private String jobResult;

  @Column(name = "result_type", length = 100)
  private String resultType;

  @Column(name = "row_version", nullable = false)
  private Integer rowVersion;

  @Transient private Integer version;

  @Transient private Long claimSeq = 0L;

  @Transient private String signalKey;

  @Transient private Instant signalTimeout;

  @Transient private String signalPayload;

  @Transient private String signalPayloadType;

  @Transient private String signalOutcome;

  @Transient private String signalRejectionReason;

  @Transient private Instant signalDeliveredAt;

  @Transient private String signalDeliveredBy;

  @Transient private String signalDeliveryId;
  @Transient private Instant targetMissingSince;

  // populated by MysqlJobStore hydrator from cold.terminal_status; never persisted via JPA
  // (PG schema does not have the column yet — added in CP3).
  @Transient private JobStatus terminalStatus;

  /** Marks this entity as read without its payload, so that a store refuses to save it. */
  public void markMetadataOnly() {
    metadataOnly = true;
  }

  /**
   * Fails if this entity was read without its payload. Every store calls it first in {@code save}.
   *
   * @throws IllegalArgumentException if saving this entity would delete the stored payload
   */
  public void requireFullyRead() {
    if (metadataOnly) {
      throw new IllegalArgumentException(
          "Job "
              + getId()
              + " was read without its payload and cannot be saved. Read it with findById first.");
    }
  }

  public UUID getId() {
    return id;
  }

  public void setId(UUID id) {
    this.id = id;
  }

  public JobStatus getStatus() {
    return status;
  }

  public void setStatus(JobStatus status) {
    this.status = status;
  }

  public JobStatus getPausedFromStatus() {
    return pausedFromStatus;
  }

  public void setPausedFromStatus(JobStatus pausedFromStatus) {
    this.pausedFromStatus = pausedFromStatus;
  }

  public Instant getScheduledTime() {
    return scheduledTime;
  }

  public void setScheduledTime(Instant scheduledTime) {
    this.scheduledTime = scheduledTime;
  }

  public JobExecutionType getJobType() {
    return jobType;
  }

  public void setJobType(JobExecutionType jobType) {
    this.jobType = jobType;
  }

  public JobType getPublicJobType() {
    return jobType != null ? jobType.toPublicType() : null;
  }

  public JobPriority getPriority() {
    return priority;
  }

  public void setPriority(JobPriority priority) {
    this.priority = priority;
  }

  public int getAttempts() {
    return attempts;
  }

  public void setAttempts(int attempts) {
    this.attempts = attempts;
  }

  public int getMaxRetries() {
    return maxRetries;
  }

  public void setMaxRetries(int maxRetries) {
    this.maxRetries = maxRetries;
  }

  public BackoffPolicy getBackoffPolicy() {
    return backoffPolicy;
  }

  public void setBackoffPolicy(BackoffPolicy backoffPolicy) {
    this.backoffPolicy = backoffPolicy;
  }

  public int getBackoffParamMs() {
    return backoffParamMs;
  }

  public void setBackoffParamMs(int backoffParamMs) {
    this.backoffParamMs = backoffParamMs;
  }

  public int getTimeoutSec() {
    return timeoutSec;
  }

  public void setTimeoutSec(int timeoutSec) {
    this.timeoutSec = timeoutSec;
  }

  public String getCronExpr() {
    return cronExpr;
  }

  public void setCronExpr(String cronExpr) {
    this.cronExpr = cronExpr;
  }

  public String getZoneId() {
    return zoneId;
  }

  public void setZoneId(String zoneId) {
    this.zoneId = zoneId;
  }

  public Instant getNextFire() {
    return nextFire;
  }

  public void setNextFire(Instant nextFire) {
    this.nextFire = nextFire;
  }

  public JobPayload getPayload() {
    return payload;
  }

  public void setPayload(JobPayload payload) {
    this.payload = payload;
  }

  public Map<String, String> getParams() {
    if (!Objects.equals(params, paramsMapJson)) {
      paramsMap = JsonMapColumns.readStringMap(params);
      paramsMapJson = params;
    }
    return paramsMap == null ? null : Collections.unmodifiableMap(paramsMap);
  }

  public void setParams(Map<String, String> params) {
    Map<String, String> copy = params == null ? null : new LinkedHashMap<>(params);
    this.params = JsonMapColumns.writeStringMap(copy);
    this.paramsMap = copy;
    this.paramsMapJson = this.params;
  }

  public boolean isEncryptedPayload() {
    return encryptedPayload;
  }

  public void setEncryptedPayload(boolean encryptedPayload) {
    this.encryptedPayload = encryptedPayload;
  }

  public String getEncryptionKeyId() {
    return encryptionKeyId;
  }

  public void setEncryptionKeyId(String encryptionKeyId) {
    this.encryptionKeyId = encryptionKeyId;
  }

  public Map<String, String> getTraceContext() {
    if (!Objects.equals(traceContext, traceContextMapJson)) {
      traceContextMap = JsonMapColumns.readStringMap(traceContext);
      traceContextMapJson = traceContext;
    }
    return traceContextMap == null ? null : Collections.unmodifiableMap(traceContextMap);
  }

  public void setTraceContext(Map<String, String> traceContext) {
    Map<String, String> copy = traceContext == null ? null : new LinkedHashMap<>(traceContext);
    this.traceContext = JsonMapColumns.writeStringMap(copy);
    this.traceContextMap = copy;
    this.traceContextMapJson = this.traceContext;
  }

  public String getTargetClass() {
    return targetClass;
  }

  public void setTargetClass(String targetClass) {
    this.targetClass = targetClass;
  }

  public String getMethodName() {
    return methodName;
  }

  public void setMethodName(String methodName) {
    this.methodName = methodName;
  }

  public String getIdempotencyKey() {
    return idempotencyKey;
  }

  public void setIdempotencyKey(String idempotencyKey) {
    this.idempotencyKey = idempotencyKey;
  }

  public String getBusinessKey() {
    return businessKey;
  }

  public void setBusinessKey(String businessKey) {
    this.businessKey = businessKey;
  }

  public List<String> getTags() {
    return tags;
  }

  public void setTags(List<String> tags) {
    this.tags = tags;
  }

  public String getResourceName() {
    return resourceName;
  }

  public void setResourceName(String resourceName) {
    this.resourceName = resourceName;
  }

  public String getExecutionTarget() {
    return executionTarget;
  }

  public void setExecutionTarget(String executionTarget) {
    this.executionTarget = KeyRule.EXECUTION_TARGET.normalizeOptionalForLookup(executionTarget);
  }

  /**
   * Restores an execution target read from storage without changing its spelling.
   *
   * @param executionTarget stored target, or null when the default applies
   * @throws IllegalArgumentException if the stored target is blank
   */
  public void restoreExecutionTarget(String executionTarget) {
    this.executionTarget = restoredKey(executionTarget, "execution target");
  }

  public JobPayload getOnSuccessPayload() {
    return onSuccessPayload;
  }

  public void setOnSuccessPayload(JobPayload onSuccessPayload) {
    this.onSuccessPayload = onSuccessPayload;
  }

  public JobPayload getOnFailurePayload() {
    return onFailurePayload;
  }

  public void setOnFailurePayload(JobPayload onFailurePayload) {
    this.onFailurePayload = onFailurePayload;
  }

  public UUID getDependsOn() {
    return dependsOn;
  }

  public UUID getRecurringMasterId() {
    return recurringMasterId;
  }

  public void setRecurringMasterId(UUID recurringMasterId) {
    this.recurringMasterId = recurringMasterId;
  }

  public void setDependsOn(UUID dependsOn) {
    this.dependsOn = dependsOn;
  }

  public UUID getSupersededBy() {
    return supersededBy;
  }

  public void setSupersededBy(UUID supersededBy) {
    this.supersededBy = supersededBy;
  }

  public String getPickedBy() {
    return pickedBy;
  }

  public void setPickedBy(String pickedBy) {
    assignPickedBy(pickedBy);
  }

  /**
   * Restores the exact claim owner read from storage or copied from an existing claim.
   *
   * @param pickedBy stored owner, or null when the job has no owner
   * @throws IllegalArgumentException if the stored owner is blank
   */
  public void restorePickedBy(String pickedBy) {
    assignPickedBy(pickedBy);
  }

  private void assignPickedBy(String pickedBy) {
    if (pickedBy != null && pickedBy.isBlank()) {
      throw new IllegalArgumentException("node id must not be null or blank");
    }
    this.pickedBy = pickedBy;
  }

  public Instant getPickedAt() {
    return pickedAt;
  }

  public void setPickedAt(Instant pickedAt) {
    this.pickedAt = pickedAt;
  }

  public String getLastError() {
    return lastError;
  }

  public void setLastError(String lastError) {
    this.lastError = lastError;
  }

  public Instant getCreatedAt() {
    return createdAt;
  }

  public void setCreatedAt(Instant createdAt) {
    this.createdAt = createdAt;
  }

  public String getCallerPrincipal() {
    return callerPrincipal;
  }

  /**
   * Write-once for non-null values. Once a non-null caller principal has been recorded, attempts to
   * overwrite it with a different value (including null) are silently ignored. Idempotent re-set to
   * the same value is allowed. Pairs with {@code @Column(updatable = false)} on the field for
   * defense in depth: JPA blocks the column at the SQL layer; this blocks in-memory mutation.
   */
  public void setCallerPrincipal(String callerPrincipal) {
    if (this.callerPrincipal != null && !this.callerPrincipal.equals(callerPrincipal)) {
      return;
    }
    this.callerPrincipal = callerPrincipal;
  }

  public Instant getUpdatedAt() {
    return updatedAt;
  }

  public void setUpdatedAt(Instant updatedAt) {
    this.updatedAt = updatedAt;
  }

  /**
   * Returns when the current or last attempt started. While the job is RUNNING this is the claim
   * time; completion records the worker-measured start. SQL stores derive the running value on read
   * from the queue row's {@code picked_at}, so the {@code scheduler_job.execution_start_time}
   * column itself stays null until the attempt completes. Null before the first claim or after a
   * manual retry of a failed job.
   */
  public Instant getExecutionStartTime() {
    return executionStartTime;
  }

  public void setExecutionStartTime(Instant executionStartTime) {
    this.executionStartTime = executionStartTime;
  }

  public Instant getExecutionEndTime() {
    return executionEndTime;
  }

  public void setExecutionEndTime(Instant executionEndTime) {
    this.executionEndTime = executionEndTime;
  }

  public Long getExecutionDurationMs() {
    return executionDurationMs;
  }

  public void setExecutionDurationMs(Long executionDurationMs) {
    this.executionDurationMs = executionDurationMs;
  }

  public Long getQueueWaitMs() {
    return queueWaitMs;
  }

  public void setQueueWaitMs(Long queueWaitMs) {
    this.queueWaitMs = queueWaitMs;
  }

  public String getJobResult() {
    return jobResult;
  }

  public void setJobResult(String jobResult) {
    this.jobResult = jobResult;
  }

  public String getResultType() {
    return resultType;
  }

  public void setResultType(String resultType) {
    this.resultType = resultType;
  }

  /**
   * Version of the job row. Every write to the job row advances it; save() rejects an entity whose
   * row version is stale.
   */
  public Integer getRowVersion() {
    return rowVersion;
  }

  /**
   * Version of the job row. Every write to the job row advances it; save() rejects an entity whose
   * row version is stale.
   */
  public void setRowVersion(Integer rowVersion) {
    this.rowVersion = rowVersion;
  }

  /**
   * Job version. save() rejects an entity whose job version is stale. On a live job, every store
   * write that changes a field save() writes back increments it.
   */
  public Integer getVersion() {
    return version;
  }

  public Long getClaimSeq() {
    return claimSeq;
  }

  public void setClaimSeq(Long claimSeq) {
    this.claimSeq = claimSeq;
  }

  /**
   * Job version. save() rejects an entity whose job version is stale. On a live job, every store
   * write that changes a field save() writes back increments it.
   */
  public void setVersion(Integer version) {
    this.version = version;
  }

  public String getSignalKey() {
    return signalKey;
  }

  /**
   * Sets the signal key verbatim. Normalize keys supplied for new waits with {@link
   * run.ratchet.api.KeyRule#SIGNAL_KEY}.
   */
  public void setSignalKey(String signalKey) {
    restoreSignalKey(signalKey);
  }

  /**
   * Restores a signal key read from storage without changing its spelling.
   *
   * @param signalKey stored key, or null when the job does not wait for a signal
   * @throws IllegalArgumentException if the stored key is blank
   */
  public void restoreSignalKey(String signalKey) {
    this.signalKey = restoredKey(signalKey, "signal key");
  }

  private static String restoredKey(String value, String fieldName) {
    if (value != null && value.isBlank()) {
      throw new IllegalArgumentException(fieldName + " must not be null or blank");
    }
    return value;
  }

  public Instant getSignalTimeout() {
    return signalTimeout;
  }

  public void setSignalTimeout(Instant signalTimeout) {
    this.signalTimeout = signalTimeout;
  }

  public String getSignalPayload() {
    return signalPayload;
  }

  public void setSignalPayload(String signalPayload) {
    this.signalPayload = signalPayload;
  }

  public String getSignalPayloadType() {
    return signalPayloadType;
  }

  public void setSignalPayloadType(String signalPayloadType) {
    this.signalPayloadType = signalPayloadType;
  }

  public String getSignalOutcome() {
    return signalOutcome;
  }

  public void setSignalOutcome(String signalOutcome) {
    this.signalOutcome = signalOutcome;
  }

  public String getSignalRejectionReason() {
    return signalRejectionReason;
  }

  public void setSignalRejectionReason(String signalRejectionReason) {
    this.signalRejectionReason = signalRejectionReason;
  }

  public Instant getSignalDeliveredAt() {
    return signalDeliveredAt;
  }

  public void setSignalDeliveredAt(Instant signalDeliveredAt) {
    this.signalDeliveredAt = signalDeliveredAt;
  }

  public String getSignalDeliveredBy() {
    return signalDeliveredBy;
  }

  public void setSignalDeliveredBy(String signalDeliveredBy) {
    this.signalDeliveredBy = signalDeliveredBy;
  }

  public String getSignalDeliveryId() {
    return signalDeliveryId;
  }

  public void setSignalDeliveryId(String signalDeliveryId) {
    this.signalDeliveryId = signalDeliveryId;
  }

  /**
   * Returns when a node first found that it does not have this job's class, method, callback or
   * workflow condition, or null. The store owns this time. {@link
   * JobRetryStore#releaseClaimForMissingTarget} and {@link JobRetryStore#markMissingTarget} write
   * it, and saving an entity ignores it.
   */
  public Instant getTargetMissingSince() {
    return targetMissingSince;
  }

  public void setTargetMissingSince(Instant targetMissingSince) {
    this.targetMissingSince = targetMissingSince;
  }

  public JobStatus getTerminalStatus() {
    return terminalStatus;
  }

  public void setTerminalStatus(JobStatus terminalStatus) {
    this.terminalStatus = terminalStatus;
  }

  @Override
  public int hashCode() {
    return Objects.hashCode(id);
  }

  @Override
  public boolean equals(Object o) {
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    JobEntity jobEntity = (JobEntity) o;
    return Objects.equals(id, jobEntity.id);
  }

  @PrePersist
  void prePersist() {
    validateRequiredFields();
    Instant now = Instant.now();
    createdAt = now;
    updatedAt = now;
  }

  @PreUpdate
  void preUpdate() {
    validateRequiredFields();
    updatedAt = Instant.now();
  }

  private void validateRequiredFields() {
    requireRequiredField(status, "status");
    requireRequiredField(scheduledTime, "scheduledTime");
    requireRequiredField(jobType, "jobType");
    requireRequiredField(priority, "priority");
    requireRequiredField(backoffPolicy, "backoffPolicy");
    requireRequiredField(cronExpr, "cronExpr");
    requireRequiredField(zoneId, "zoneId");
    requireRequiredField(payload, "payload");
    requireRequiredField(idempotencyKey, "idempotencyKey");
  }

  private static void requireRequiredField(Object value, String fieldName) {
    if (value == null) {
      throw new IllegalStateException("JobEntity." + fieldName + " is required");
    }
  }
}
