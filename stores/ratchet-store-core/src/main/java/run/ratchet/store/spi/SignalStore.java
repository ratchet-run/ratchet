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
package run.ratchet.store.spi;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import run.ratchet.api.Incubating;
import run.ratchet.api.Nullable;
import run.ratchet.store.entity.JobEntity;

/**
 * Store operations for signal-waiting jobs.
 *
 * <p>Signal delivery uses atomic bulk updates ({@link #deliverSignalByKey}) rather than a
 * fetch-then-CAS-per-row pattern to eliminate TOCTOU races where concurrent deliveries would
 * double-unblock the same WAITING set.
 */
@Incubating
public interface SignalStore {

  /**
   * Returns at most {@code limit} waits of WAITING jobs with a deadline at or before {@code now},
   * oldest deadline first. Break ties by job id. Each store chooses its id order and must use it on
   * every call.
   *
   * <p>Read only the four result fields. Never read the payload, callbacks, params or any other
   * part of the job. Include jobs that cannot be decoded so the engine can name them in the log and
   * continue with the others.
   *
   * <p>Keep the signal key spelling from storage. Return the live queue version ({@link
   * JobEntity#getVersion()}) from the same read as the status and deadline. The scanner uses it to
   * fence its write.
   *
   * <p>Transaction attribute: {@code SUPPORTS}.
   *
   * @param now deadline cutoff
   * @param limit maximum number of waits to return
   * @param after return only waits after this position, or start at the front if null. The job may
   *     have changed or disappeared since the previous call.
   * @return expired waits, never null
   * @throws IllegalArgumentException if {@code limit} is not positive
   * @throws RuntimeException when the store cannot read expired waits
   */
  List<ExpiredSignalWait> findTimedOutSignalJobs(
      Instant now, int limit, @Nullable ExpiredSignalWait after);

  /**
   * Delivers a signal to one WAITING job.
   *
   * <p><b>Transaction attribute:</b> {@code REQUIRED}. The WAITING-to-PENDING update and delivery
   * metadata write must be atomic. Implementations must throw if the update cannot be completed; a
   * normal return value means the delivery transaction committed for that many rows.
   *
   * <p>{@code payloadType} is a short marker classifying the stored payload. Exactly two values are
   * defined: {@code "RAW"} for a payload delivered through {@code deliverSignal(.., Serializable)},
   * and {@code "DECISION"} for a {@link run.ratchet.api.SignalDecision}. Stores persist it verbatim
   * in a {@code VARCHAR(16)} column and do not interpret it; the runtime switches on {@code
   * "DECISION"} when hydrating the executing job.
   *
   * <p>Delivery increments the job version ({@link JobEntity#getVersion()}), so a save of an entity
   * read before it fails its version check. This also applies to {@link #deliverSignalByKey}.
   *
   * @throws RuntimeException when the store cannot complete the delivery atomically
   */
  int deliverSignalById(
      UUID jobId,
      String payload,
      String payloadType,
      String outcome,
      String rejectionReason,
      String deliveredBy,
      Instant deliveredAt,
      String deliveryId);

  /**
   * Delivers a signal to all WAITING jobs with the exact supplied signal key.
   *
   * <p><b>Transaction attribute:</b> {@code REQUIRED}. Implementations must use one atomic bulk
   * update, or the store's closest equivalent, so concurrent deliveries cannot unblock the same
   * jobs twice. Implementations must throw if the update cannot be completed; a normal return value
   * means the delivery transaction committed for that many rows.
   *
   * <p>{@code payloadType} carries the same {@code "RAW"}/{@code "DECISION"} marker contract
   * described on {@link #deliverSignalById}.
   *
   * @param signalKey nonblank key in its canonical form for a new delivery, or the exact spelling
   *     read from storage for an existing wait. The store compares the supplied value verbatim.
   * @throws IllegalArgumentException if the key is null or blank
   * @throws RuntimeException when the store cannot complete the delivery atomically
   */
  int deliverSignalByKey(
      String signalKey,
      String payload,
      String payloadType,
      String outcome,
      String rejectionReason,
      String deliveredBy,
      Instant deliveredAt,
      String deliveryId);

  /**
   * Returns jobs updated by a signal delivery token. Used for per-job events after bulk delivery.
   *
   * <p><b>Transaction attribute:</b> {@code SUPPORTS}. This method reads the result of a completed
   * delivery and must not start its own write transaction.
   *
   * @return an empty list if {@code deliveryId} is unknown; never null
   * @throws RuntimeException when the store cannot read delivery results
   */
  List<JobEntity> findJobsBySignalDeliveryId(String deliveryId);
}
