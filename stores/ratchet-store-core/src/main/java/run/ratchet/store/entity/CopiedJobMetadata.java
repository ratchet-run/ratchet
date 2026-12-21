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

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobStatus;
import run.ratchet.api.JobType;

final class CopiedJobMetadata implements JobMetadata {
  private final UUID id;
  private final JobStatus status;
  private final JobStatus pausedFromStatus;
  private final Instant scheduledTime;
  private final JobExecutionType jobType;
  private final JobType publicJobType;
  private final JobPriority priority;
  private final int attempts;
  private final int maxRetries;
  private final int backoffParamMs;
  private final int timeoutSec;
  private final String cronExpr;
  private final String zoneId;
  private final Instant nextFire;
  private final boolean encryptedPayload;
  private final String encryptionKeyId;
  private final String targetClass;
  private final String methodName;
  private final String idempotencyKey;
  private final String businessKey;
  private final String resourceName;
  private final String executionTarget;
  private final UUID dependsOn;
  private final UUID recurringMasterId;
  private final UUID supersededBy;
  private final String pickedBy;
  private final Instant pickedAt;
  private final String lastError;
  private final Instant createdAt;
  private final String callerPrincipal;
  private final Instant updatedAt;
  private final Instant executionStartTime;
  private final Instant executionEndTime;
  private final Long executionDurationMs;
  private final Long queueWaitMs;
  private final String resultType;
  private final Integer rowVersion;
  private final Integer version;
  private final Long claimSeq;
  private final String signalKey;
  private final Instant signalTimeout;
  private final String signalPayloadType;
  private final String signalOutcome;
  private final String signalRejectionReason;
  private final Instant signalDeliveredAt;
  private final String signalDeliveredBy;
  private final String signalDeliveryId;
  private final Instant targetMissingSince;
  private final JobStatus terminalStatus;

  CopiedJobMetadata(JobEntity job) {
    id = job.getId();
    status = job.getStatus();
    pausedFromStatus = job.getPausedFromStatus();
    scheduledTime = job.getScheduledTime();
    jobType = job.getJobType();
    publicJobType = job.getPublicJobType();
    priority = job.getPriority();
    attempts = job.getAttempts();
    maxRetries = job.getMaxRetries();
    backoffParamMs = job.getBackoffParamMs();
    timeoutSec = job.getTimeoutSec();
    cronExpr = job.getCronExpr();
    zoneId = job.getZoneId();
    nextFire = job.getNextFire();
    encryptedPayload = job.isEncryptedPayload();
    encryptionKeyId = job.getEncryptionKeyId();
    targetClass = job.getTargetClass();
    methodName = job.getMethodName();
    idempotencyKey = job.getIdempotencyKey();
    businessKey = job.getBusinessKey();
    resourceName = job.getResourceName();
    executionTarget = job.getExecutionTarget();
    dependsOn = job.getDependsOn();
    recurringMasterId = job.getRecurringMasterId();
    supersededBy = job.getSupersededBy();
    pickedBy = job.getPickedBy();
    pickedAt = job.getPickedAt();
    lastError = job.getLastError();
    createdAt = job.getCreatedAt();
    callerPrincipal = job.getCallerPrincipal();
    updatedAt = job.getUpdatedAt();
    executionStartTime = job.getExecutionStartTime();
    executionEndTime = job.getExecutionEndTime();
    executionDurationMs = job.getExecutionDurationMs();
    queueWaitMs = job.getQueueWaitMs();
    resultType = job.getResultType();
    rowVersion = job.getRowVersion();
    version = job.getVersion();
    claimSeq = job.getClaimSeq();
    signalKey = job.getSignalKey();
    signalTimeout = job.getSignalTimeout();
    signalPayloadType = job.getSignalPayloadType();
    signalOutcome = job.getSignalOutcome();
    signalRejectionReason = job.getSignalRejectionReason();
    signalDeliveredAt = job.getSignalDeliveredAt();
    signalDeliveredBy = job.getSignalDeliveredBy();
    signalDeliveryId = job.getSignalDeliveryId();
    targetMissingSince = job.getTargetMissingSince();
    terminalStatus = job.getTerminalStatus();
  }

  @Override
  public UUID getId() {
    return id;
  }

  @Override
  public JobStatus getStatus() {
    return status;
  }

  @Override
  public JobStatus getPausedFromStatus() {
    return pausedFromStatus;
  }

  @Override
  public Instant getScheduledTime() {
    return scheduledTime;
  }

  @Override
  public JobExecutionType getJobType() {
    return jobType;
  }

  @Override
  public JobType getPublicJobType() {
    return publicJobType;
  }

  @Override
  public JobPriority getPriority() {
    return priority;
  }

  @Override
  public int getAttempts() {
    return attempts;
  }

  @Override
  public int getMaxRetries() {
    return maxRetries;
  }

  @Override
  public int getBackoffParamMs() {
    return backoffParamMs;
  }

  @Override
  public int getTimeoutSec() {
    return timeoutSec;
  }

  @Override
  public String getCronExpr() {
    return cronExpr;
  }

  @Override
  public String getZoneId() {
    return zoneId;
  }

  @Override
  public Instant getNextFire() {
    return nextFire;
  }

  @Override
  public boolean isEncryptedPayload() {
    return encryptedPayload;
  }

  @Override
  public String getEncryptionKeyId() {
    return encryptionKeyId;
  }

  @Override
  public String getTargetClass() {
    return targetClass;
  }

  @Override
  public String getMethodName() {
    return methodName;
  }

  @Override
  public String getIdempotencyKey() {
    return idempotencyKey;
  }

  @Override
  public String getBusinessKey() {
    return businessKey;
  }

  @Override
  public String getResourceName() {
    return resourceName;
  }

  @Override
  public String getExecutionTarget() {
    return executionTarget;
  }

  @Override
  public UUID getDependsOn() {
    return dependsOn;
  }

  @Override
  public UUID getRecurringMasterId() {
    return recurringMasterId;
  }

  @Override
  public UUID getSupersededBy() {
    return supersededBy;
  }

  @Override
  public String getPickedBy() {
    return pickedBy;
  }

  @Override
  public Instant getPickedAt() {
    return pickedAt;
  }

  @Override
  public String getLastError() {
    return lastError;
  }

  @Override
  public Instant getCreatedAt() {
    return createdAt;
  }

  @Override
  public String getCallerPrincipal() {
    return callerPrincipal;
  }

  @Override
  public Instant getUpdatedAt() {
    return updatedAt;
  }

  @Override
  public Instant getExecutionStartTime() {
    return executionStartTime;
  }

  @Override
  public Instant getExecutionEndTime() {
    return executionEndTime;
  }

  @Override
  public Long getExecutionDurationMs() {
    return executionDurationMs;
  }

  @Override
  public Long getQueueWaitMs() {
    return queueWaitMs;
  }

  @Override
  public String getResultType() {
    return resultType;
  }

  @Override
  public Integer getRowVersion() {
    return rowVersion;
  }

  @Override
  public Integer getVersion() {
    return version;
  }

  @Override
  public Long getClaimSeq() {
    return claimSeq;
  }

  @Override
  public String getSignalKey() {
    return signalKey;
  }

  @Override
  public Instant getSignalTimeout() {
    return signalTimeout;
  }

  @Override
  public String getSignalPayloadType() {
    return signalPayloadType;
  }

  @Override
  public String getSignalOutcome() {
    return signalOutcome;
  }

  @Override
  public String getSignalRejectionReason() {
    return signalRejectionReason;
  }

  @Override
  public Instant getSignalDeliveredAt() {
    return signalDeliveredAt;
  }

  @Override
  public String getSignalDeliveredBy() {
    return signalDeliveredBy;
  }

  @Override
  public String getSignalDeliveryId() {
    return signalDeliveryId;
  }

  @Override
  public Instant getTargetMissingSince() {
    return targetMissingSince;
  }

  @Override
  public JobStatus getTerminalStatus() {
    return terminalStatus;
  }

  @Override
  public boolean equals(Object other) {
    if (this == other) return true;
    if (!(other instanceof CopiedJobMetadata that)) return false;
    return Objects.equals(id, that.id)
        && Objects.equals(status, that.status)
        && Objects.equals(pausedFromStatus, that.pausedFromStatus)
        && Objects.equals(scheduledTime, that.scheduledTime)
        && Objects.equals(jobType, that.jobType)
        && Objects.equals(publicJobType, that.publicJobType)
        && Objects.equals(priority, that.priority)
        && attempts == that.attempts
        && maxRetries == that.maxRetries
        && backoffParamMs == that.backoffParamMs
        && timeoutSec == that.timeoutSec
        && Objects.equals(cronExpr, that.cronExpr)
        && Objects.equals(zoneId, that.zoneId)
        && Objects.equals(nextFire, that.nextFire)
        && encryptedPayload == that.encryptedPayload
        && Objects.equals(encryptionKeyId, that.encryptionKeyId)
        && Objects.equals(targetClass, that.targetClass)
        && Objects.equals(methodName, that.methodName)
        && Objects.equals(idempotencyKey, that.idempotencyKey)
        && Objects.equals(businessKey, that.businessKey)
        && Objects.equals(resourceName, that.resourceName)
        && Objects.equals(executionTarget, that.executionTarget)
        && Objects.equals(dependsOn, that.dependsOn)
        && Objects.equals(recurringMasterId, that.recurringMasterId)
        && Objects.equals(supersededBy, that.supersededBy)
        && Objects.equals(pickedBy, that.pickedBy)
        && Objects.equals(pickedAt, that.pickedAt)
        && Objects.equals(lastError, that.lastError)
        && Objects.equals(createdAt, that.createdAt)
        && Objects.equals(callerPrincipal, that.callerPrincipal)
        && Objects.equals(updatedAt, that.updatedAt)
        && Objects.equals(executionStartTime, that.executionStartTime)
        && Objects.equals(executionEndTime, that.executionEndTime)
        && Objects.equals(executionDurationMs, that.executionDurationMs)
        && Objects.equals(queueWaitMs, that.queueWaitMs)
        && Objects.equals(resultType, that.resultType)
        && Objects.equals(rowVersion, that.rowVersion)
        && Objects.equals(version, that.version)
        && Objects.equals(claimSeq, that.claimSeq)
        && Objects.equals(signalKey, that.signalKey)
        && Objects.equals(signalTimeout, that.signalTimeout)
        && Objects.equals(signalPayloadType, that.signalPayloadType)
        && Objects.equals(signalOutcome, that.signalOutcome)
        && Objects.equals(signalRejectionReason, that.signalRejectionReason)
        && Objects.equals(signalDeliveredAt, that.signalDeliveredAt)
        && Objects.equals(signalDeliveredBy, that.signalDeliveredBy)
        && Objects.equals(signalDeliveryId, that.signalDeliveryId)
        && Objects.equals(targetMissingSince, that.targetMissingSince)
        && Objects.equals(terminalStatus, that.terminalStatus);
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        id,
        status,
        pausedFromStatus,
        scheduledTime,
        jobType,
        publicJobType,
        priority,
        attempts,
        maxRetries,
        backoffParamMs,
        timeoutSec,
        cronExpr,
        zoneId,
        nextFire,
        encryptedPayload,
        encryptionKeyId,
        targetClass,
        methodName,
        idempotencyKey,
        businessKey,
        resourceName,
        executionTarget,
        dependsOn,
        recurringMasterId,
        supersededBy,
        pickedBy,
        pickedAt,
        lastError,
        createdAt,
        callerPrincipal,
        updatedAt,
        executionStartTime,
        executionEndTime,
        executionDurationMs,
        queueWaitMs,
        resultType,
        rowVersion,
        version,
        claimSeq,
        signalKey,
        signalTimeout,
        signalPayloadType,
        signalOutcome,
        signalRejectionReason,
        signalDeliveredAt,
        signalDeliveredBy,
        signalDeliveryId,
        targetMissingSince,
        terminalStatus);
  }

  @Override
  public String toString() {
    return "JobMetadata[id=" + id + ", status=" + status + "]";
  }
}
