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
import java.util.UUID;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobStatus;
import run.ratchet.api.JobType;

/**
 * What a store can read of a job without reading or decoding its stored data. A metadata read
 * returns an immutable copy that is never a {@link JobEntity}, so it cannot be saved or have a
 * result bound to it. JobEntity also implements this interface so code that only reads metadata can
 * accept either.
 */
public interface JobMetadata {
  static JobMetadata copyOf(JobEntity job) {
    return new CopiedJobMetadata(job);
  }

  UUID getId();

  JobStatus getStatus();

  JobStatus getPausedFromStatus();

  Instant getScheduledTime();

  JobExecutionType getJobType();

  JobType getPublicJobType();

  JobPriority getPriority();

  int getAttempts();

  int getMaxRetries();

  int getBackoffParamMs();

  int getTimeoutSec();

  String getCronExpr();

  String getZoneId();

  Instant getNextFire();

  boolean isEncryptedPayload();

  String getEncryptionKeyId();

  String getTargetClass();

  String getMethodName();

  String getIdempotencyKey();

  String getBusinessKey();

  String getResourceName();

  String getExecutionTarget();

  UUID getDependsOn();

  UUID getRecurringMasterId();

  UUID getSupersededBy();

  String getPickedBy();

  Instant getPickedAt();

  String getLastError();

  Instant getCreatedAt();

  String getCallerPrincipal();

  Instant getUpdatedAt();

  Instant getExecutionStartTime();

  Instant getExecutionEndTime();

  Long getExecutionDurationMs();

  Long getQueueWaitMs();

  String getResultType();

  Integer getRowVersion();

  Integer getVersion();

  Long getClaimSeq();

  String getSignalKey();

  Instant getSignalTimeout();

  String getSignalPayloadType();

  String getSignalOutcome();

  String getSignalRejectionReason();

  Instant getSignalDeliveredAt();

  String getSignalDeliveredBy();

  String getSignalDeliveryId();

  Instant getTargetMissingSince();

  JobStatus getTerminalStatus();
}
