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
package run.ratchet.api;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeoutException;
import run.ratchet.api.exception.DuplicateBusinessKeyException;
import run.ratchet.api.exception.DuplicateIdempotencyKeyException;
import run.ratchet.api.exception.PayloadTooLargeException;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.api.exception.ResourceNotConfiguredException;
import run.ratchet.api.exception.SignalTimeoutException;

/**
 * Fluent builder for configuring and submitting individual jobs. Supports chaining, conditional
 * branching, retry policies, and lifecycle callbacks.
 *
 * <pre>{@code
 * JobHandle handle = schedulerService.enqueue(() -> processOrder(orderId))
 *     .withPriority(JobPriority.HIGH)
 *     .withTimeout(Duration.ofMinutes(5))
 *     .withMaxRetries(3)
 *     .withBackoff(BackoffPolicy.EXPONENTIAL, Duration.ofSeconds(10))
 *     .withTags("order-processing", "customer-123")
 *     .onSuccess(ctx -> orderEvents.processed(ctx, orderId))
 *     .onFailure((ctx, error) -> alertService.sendAlert(ctx, error))
 *     .submit();
 * }</pre>
 *
 * <p>Instances are obtained through {@link JobSubmitter} methods.
 *
 * @see JobSubmitter
 * @see JobOptions
 * @see JobHandle
 * @since 0.1
 */
@Incubating
public interface JobBuilder {

  /**
   * Marks this job as signal-waiting. The job is created in {@link JobStatus#WAITING} status and
   * will not execute until a signal is delivered via {@link
   * JobSchedulerService#deliverSignal(java.util.UUID, java.io.Serializable) deliverSignal(jobId,
   * payload)} or {@link JobSchedulerService#deliverSignal(String, java.io.Serializable)
   * deliverSignal(signalKey, payload)}. Structured approval/rejection decisions may also be
   * delivered with {@link JobSchedulerService#deliverSignal(java.util.UUID, SignalDecision)
   * deliverSignal(jobId, decision)}.
   *
   * <p>If the signal is not delivered within {@code timeout}, timeout handling happens
   * asynchronously: the stored job is retried or transitions to FAILED with a {@link
   * SignalTimeoutException}. This method throws only for invalid signal-wait configuration.
   *
   * @param signalKey the named signal this job waits for; used for broadcast delivery
   * @param timeout maximum wait duration before the job fails; must be positive
   * @return this builder
   * @throws IllegalArgumentException if {@code signalKey} is blank, contains an ISO control
   *     character, or exceeds 255 UTF-16 code units after stripping surrounding whitespace, or if
   *     {@code timeout} is null or non-positive
   */
  JobBuilder awaitSignal(String signalKey, Duration timeout);

  /**
   * Adds a workflow branch with a human-readable description for monitoring.
   *
   * <p>Workflow routing is exclusive: branches are evaluated by condition priority (lower numbers
   * first), then by registration order. The first matching branch is scheduled and all remaining
   * sibling branches are canceled.
   *
   * @param condition predicate evaluated against the parent job result
   * @param next task scheduled when {@code condition} is satisfied
   * @param description human-readable label surfaced in monitoring views
   * @return this builder
   */
  JobBuilder branch(
      WorkflowCondition condition, SerializableCheckedRunnable next, String description);

  /**
   * Marks this job for immediate execution notification, bypassing the adaptive polling delay.
   *
   * <p>Jobs with CRITICAL priority or zero delay are treated as immediate automatically.
   *
   * @return this builder
   */
  JobBuilder immediate();

  /**
   * Registers a callback invoked once after this job fails terminally, after retries are exhausted.
   * This includes a hard timeout on the final attempt and a signal wait that times out with no
   * retries left. On a hard timeout, it runs on the timeout watchdog's thread while the interrupted
   * original worker may still be running. On a signal timeout, it runs on the thread that scans for
   * expired signal waits.
   *
   * <p>The callback receives the live context of the finished job and the exception from the final
   * attempt. Hard timeouts supply a {@link TimeoutException}; signal timeouts supply a {@link
   * SignalTimeoutException}. Use a reference to a public static or CDI bean method, or a lambda
   * with exactly one public method call that passes ctx and error straight through, optionally with
   * captured values. Read ctx or error inside that method, not inside the lambda.
   *
   * <p>Runs when the job ends FAILED through:
   *
   * <ul>
   *   <li>The final attempt fails, or a non-retryable failure occurs (including an undecryptable
   *       signal payload).
   *   <li>Failure handling itself fails and the last-resort path commits FAILED; the callback
   *       receives the original failure.
   *   <li>A hard timeout occurs on the final attempt (TimeoutException), on the watchdog thread.
   *   <li>A signal wait times out with no retries left (SignalTimeoutException), on the
   *       signal-timeout scanner thread.
   *   <li>The node retry buffer exceeds its hard cap and the claimed job is dead-lettered
   *       (IllegalStateException), on the polling thread or retry-buffer drainer thread.
   * </ul>
   *
   * <p>Does not run when:
   *
   * <ul>
   *   <li>The job is canceled: it ends CANCELED, not FAILED.
   *   <li>Orphan recovery returns the job to PENDING; a later run may fail and run the callback.
   *   <li>A job row cannot be decrypted when loaded: the encrypted job payload, parameters, and
   *       callback payloads load as one unit, so the callback payload is unavailable.
   * </ul>
   *
   * <p>The callback runs at most once per terminal FAILED transition, after that transition
   * commits. An admin retry resets the FAILED job to PENDING, so a later failure can run the
   * callback again. An exception or error thrown by the callback is logged and reported as a
   * JobCallbackFailedEvent without changing the job outcome.
   *
   * @param handler failure callback; receives the job context and failure
   * @return this builder
   */
  JobBuilder onFailure(SerializableBiConsumer<JobContext, Throwable> handler);

  /**
   * Registers a callback invoked after this job succeeds.
   *
   * <p>The callback receives the live context of the finished job. Use a reference to a public
   * static or CDI bean method, or a lambda with exactly one public method call that passes ctx
   * straight through, optionally with captured values. Read ctx inside that method, not inside the
   * lambda.
   *
   * @param handler success callback; receives the job context
   * @return this builder
   */
  JobBuilder onSuccess(SerializableConsumer<JobContext> handler);

  /**
   * Persists the job and returns a handle to it.
   *
   * <p><b>Transaction attribute:</b> {@code REQUIRED}. Non-terminal builder methods are in-memory
   * only and do not participate in a transaction.
   *
   * <p>{@link DuplicateBusinessKeyException} leaves the caller's transaction usable. Ratchet checks
   * and reserves the business key before writing anything. The caller can catch the exception and
   * commit its own work. This applies to an active job found up front, a recurring holder, a holder
   * committed during the caller's transaction, and a concurrent winner. A losing submission waits
   * until the winner's transaction ends. It then throws, or succeeds if the winner rolled back.
   * With a custom idempotency key matching the winner's, it returns the winner's handle instead.
   *
   * <p>{@link DuplicateIdempotencyKeyException} leaves the caller's transaction usable and is
   * thrown only if the original handle cannot be resolved. {@link RatchetTransientStoreException}
   * leaves the transaction rollback-only. This also applies to a MySQL deadlock victim when two or
   * more submissions wait on a winner that rolls back, and to a PostgreSQL serialization failure
   * when the caller uses an isolation level above READ COMMITTED. Retry in a fresh transaction.
   *
   * <p>On MySQL and SQL Server, after the store reports a business-key conflict, the caller keeps a
   * lock on the holder's key until its transaction ends. The holder's completion waits for that
   * lock. Keep the caller's transaction short.
   *
   * <p>Only the submission's own key check leaves the caller's transaction usable on a duplicate
   * key. A duplicate key raised by other work inside the submission is rethrown as {@link
   * IllegalStateException} with the original as its cause, so the transaction rolls back.
   *
   * @return a handle to the persisted job
   * @throws DuplicateBusinessKeyException if an active job already holds this builder's business
   *     key with a different idempotency key
   * @throws DuplicateIdempotencyKeyException if a concurrent submission wins the same idempotency
   *     key and its original handle cannot be resolved
   * @throws RatchetTransientStoreException if the lookup after a business-key conflict fails, or
   *     another transient store failure occurs; retry in a fresh transaction
   * @throws PayloadTooLargeException if the task or a persisted callback/branch exceeds the
   *     configured serialized-payload limit
   */
  JobHandle submit();

  /**
   * Appends a task to the execution chain.
   *
   * @param next the next task to run after this job's task completes successfully
   * @return this builder
   */
  JobBuilder then(SerializableCheckedRunnable next);

  /**
   * Appends a step that receives the result of the immediately preceding step.
   *
   * <p>Use {@code (Report report) -> service.use(report)} or {@code service::use}. The builder does
   * not track result types, so an untyped lambda infers {@code Object}. The value is copied when
   * the earlier job completes and stays fixed across retries.
   *
   * @param <T> result parameter type
   * @param next a single public method call accepting the result as an argument
   * @return this builder
   */
  <T> JobBuilder thenWithResult(SerializableCheckedConsumer<T> next);

  /**
   * Schedules a separate job to run if this job fails.
   *
   * @param next the task to schedule on failure
   * @return this builder
   */
  JobBuilder thenOnFailure(SerializableCheckedRunnable next);

  /**
   * Schedules a separate job to run if this job succeeds.
   *
   * @param next the task to schedule on success
   * @return this builder
   */
  JobBuilder thenOnSuccess(SerializableCheckedRunnable next);

  /**
   * Adds a success branch that receives the root job's result.
   *
   * <p>Use {@code (Report report) -> service.use(report)} or {@code service::use}. The builder does
   * not track result types, so an untyped lambda infers {@code Object}. The value is copied when
   * the earlier job completes and stays fixed across retries.
   *
   * @param <T> result parameter type
   * @param next a single public method call accepting the result as an argument
   * @return this builder
   */
  <T> JobBuilder thenOnSuccessWithResult(SerializableCheckedConsumer<T> next);

  /**
   * Schedules a job when a predicate on {@link JobResult} is true.
   *
   * <p>If multiple registered conditions match, only the first eligible branch is scheduled and its
   * siblings are canceled. Equal-priority branches retain registration order.
   *
   * @param <T> the result type expected by {@code condition}
   * @param condition predicate evaluated against the parent job result
   * @param next task scheduled when {@code condition} is satisfied
   * @return this builder
   */
  <T> JobBuilder when(
      SerializablePredicate<JobResult<T>> condition, SerializableCheckedRunnable next);

  /**
   * Schedules a job when a predicate on {@link JobResult} is true.
   *
   * <p>If multiple registered conditions match, only the first match in lowest-numbered-priority
   * order is scheduled. Equal-priority branches retain registration order; every remaining sibling
   * is canceled.
   *
   * @param <T> the result type expected by {@code condition}
   * @param condition predicate evaluated against the parent job result
   * @param next task scheduled when {@code condition} is satisfied
   * @param priority evaluation order when multiple conditions overlap (lower numbers first)
   * @return this builder
   */
  <T> JobBuilder when(
      SerializablePredicate<JobResult<T>> condition,
      SerializableCheckedRunnable next,
      int priority);

  /**
   * Schedules a job based on the job's return value.
   *
   * <p>If multiple registered conditions match, only the first eligible branch is scheduled and its
   * siblings are canceled. Equal-priority branches retain registration order.
   *
   * @param <T> the return value type expected by {@code condition}
   * @param condition predicate evaluated against the parent job's return value
   * @param next task scheduled when {@code condition} returns {@code true}
   * @return this builder
   */
  <T> JobBuilder whenResult(
      SerializableFunction<T, Boolean> condition, SerializableCheckedRunnable next);

  /**
   * Schedules a job based on the job's return value.
   *
   * <p>If multiple registered conditions match, only the first match in lowest-numbered-priority
   * order is scheduled. Equal-priority branches retain registration order; every remaining sibling
   * is canceled.
   *
   * @param <T> the return value type expected by {@code condition}
   * @param condition predicate evaluated against the parent job's return value
   * @param next task scheduled when {@code condition} returns {@code true}
   * @param priority evaluation order when multiple conditions overlap (lower numbers first)
   * @return this builder
   */
  <T> JobBuilder whenResult(
      SerializableFunction<T, Boolean> condition, SerializableCheckedRunnable next, int priority);

  /**
   * Overrides the auto-generated idempotency key with a custom key.
   *
   * <p>A UUID is auto-generated at builder creation time. Use this when an external ID (e.g. a
   * webhook delivery ID or payment request ID) should map to exactly one job permanently. Unlike
   * {@link #withBusinessKey(String)}, once consumed this key is never reusable. A duplicate
   * submission returns the original job's handle rather than creating a second job.
   *
   * <p>When two submissions race on the same key, the loser waits until the winner's transaction
   * ends, then returns the original handle if the winner commits. The caller's transaction stays
   * usable. If the winner rolls back, submission can proceed. If the winner commits but the
   * original job cannot be looked up, the loser throws {@link DuplicateIdempotencyKeyException}
   * instead, and the caller's transaction still stays usable. If the two submissions also share a
   * business key, a lookup that finds no job throws {@link DuplicateBusinessKeyException} and the
   * caller's transaction stays usable. A lookup that fails throws {@link
   * RatchetTransientStoreException} and marks the transaction rollback-only. On MySQL the wait is
   * bounded by {@code innodb_lock_wait_timeout}. If the wait times out, submission throws {@link
   * RatchetTransientStoreException} and marks the caller's transaction rollback-only. Roll it back
   * and retry in a new transaction. With the MongoDB store, the winner's job write commits in its
   * own transaction, so rolling back the winner's caller transaction does not release the key, and
   * the loser returns the original handle. Task execution remains at least once.
   *
   * <p>The key is persisted in a UUID-sized {@code VARCHAR(36)} column. After trimming, it must
   * contain at most 36 printable ASCII characters ({@code U+0020} through {@code U+007E}), the same
   * subset as {@link #withBusinessKey(String)}, so every store keeps it unchanged. This method
   * trims and checks the key as soon as it is called, so an invalid key throws here. {@link
   * #withBusinessKey(String)} accepts up to 255 characters. The auto-generated default is a
   * 36-character UUID.
   *
   * <p>If your natural key is longer than 36 characters or contains other characters, hash it to a
   * 36-character value first, for example {@code
   * UUID.nameUUIDFromBytes(naturalKey.getBytes(StandardCharsets.UTF_8)) .toString()}.
   *
   * <p>Only the submission's own key check leaves the caller's transaction usable on a duplicate
   * key. A duplicate key raised by other work inside the submission is rethrown as {@link
   * IllegalStateException} with the original as its cause, so the transaction rolls back.
   *
   * @param key if null or blank, the auto-generated UUID is kept
   * @return this builder
   * @throws IllegalArgumentException if the trimmed key is longer than 36 characters or contains a
   *     character outside printable ASCII
   */
  JobBuilder withIdempotencyKey(String key);

  /**
   * Prevents concurrent execution against the same entity.
   *
   * <p>Unlike {@link #withIdempotencyKey(String)}, multiple completed jobs may share the same key;
   * only active (PENDING/RUNNING/PAUSED/WAITING) jobs are blocked. {@link #submit()} throws {@link
   * DuplicateBusinessKeyException} while an active job holds the key, unless its idempotency key
   * matches this builder's custom key, in which case the original handle is returned. A RUNNING job
   * that is cancelled keeps the key until its body ends, and then the worker releases it. If that
   * release fails or the node stops, the key stays held until a retry, an orphan scan or the node's
   * restart releases it. Otherwise the orphan scan removes it, normally on its first run after the
   * hold's limit. The limit is the cancel time plus the job's timeout (or {@code
   * ratchet.timeout.default-sla-seconds}), plus {@code ratchet.node.orphan-grace-seconds}, plus
   * {@code ratchet.node.orphan-scan-interval-seconds}. See {@link JobSchedulerService#cancelJob}.
   *
   * <p>Ratchet checks and reserves the key before writing anything. A duplicate leaves the caller's
   * transaction usable, including a recurring holder or a holder committed after the caller's first
   * read. The caller can catch it and commit its own work. A concurrent loser waits until the
   * winner's transaction ends, then throws or succeeds if the winner rolled back. A matching custom
   * idempotency key returns the winner's handle.
   *
   * <p>On MySQL and SQL Server, a reported store conflict leaves a lock on the holder's key until
   * the caller's transaction ends. Holder completion waits for that lock, so keep the transaction
   * short. See {@link #submit()} for failures that still leave it rollback-only: transient store
   * failures, MySQL deadlock victims and PostgreSQL serialization failures above READ COMMITTED.
   *
   * <p>After trimming, the key must contain at most 255 printable ASCII characters ({@code U+0020}
   * through {@code U+007E}). The portable subset has the same byte width under Oracle's
   * byte-counted columns and SQL Server's collation-dependent {@code VARCHAR} columns. Invalid keys
   * are rejected rather than truncated or converted.
   *
   * <p>Only the submission's own key check leaves the caller's transaction usable on a duplicate
   * key. A duplicate key raised by other work inside the submission is rethrown as {@link
   * IllegalStateException} with the original as its cause, so the transaction rolls back.
   *
   * @param key if null or blank, no concurrent execution blocking is performed
   * @return this builder
   * @throws IllegalArgumentException if the normalized key is too long or contains a character
   *     outside the portable subset
   */
  JobBuilder withBusinessKey(String key);

  /**
   * Acquires a permit from the named resource pool before execution; reschedules if at capacity.
   *
   * <p>The resource needs a limit, set with {@link ResourceLimits#setResourceLimit(ResourceLimit)},
   * before the job is submitted. {@code submit()} throws {@link ResourceNotConfiguredException},
   * and writes nothing, for a resource with no limit. It throws {@link
   * UnsupportedOperationException} if the store does not advertise the {@code ResourcePermitStore}
   * capability.
   *
   * @param resourceName if null or blank, no resource limiting is applied; otherwise trimmed
   * @return this builder
   * @throws IllegalArgumentException if the trimmed name is longer than 100 characters or has a
   *     character outside printable ASCII (U+0020-U+007E)
   */
  JobBuilder withResource(String resourceName);

  /**
   * Routes this job to the virtual executor pool ({@link ExecutorTargets#VIRTUAL}).
   *
   * <p>Mutually exclusive with {@link #platform()}; last call wins. Calling neither leaves the job
   * on the deployment's default threading mode. If no virtual executor is configured, the job falls
   * back to the platform pool (observed via a metric and a one-time warning) — the target selects a
   * configured pool, not a guaranteed thread type.
   *
   * <p>An execution target confers no scheduling priority: under platform saturation a poll tick
   * may fill its batch with platform-targeted jobs and defer virtual-targeted ones by up to one
   * poll interval. This is bounded, not starvation.
   *
   * @return this builder
   */
  JobBuilder virtual();

  /**
   * Routes this job to the platform executor pool ({@link ExecutorTargets#PLATFORM}).
   *
   * <p>Mutually exclusive with {@link #virtual()}; last call wins. Calling neither leaves the job
   * on the deployment's default threading mode. The platform pool is always present.
   *
   * @return this builder
   */
  JobBuilder platform();

  /**
   * Sets the backoff policy and base delay for retries.
   *
   * <p>The setting also applies to the job's chain steps and workflow branches.
   *
   * @param policy the backoff strategy applied between retry attempts
   * @param param policy-specific base delay (e.g. initial delay for {@code EXPONENTIAL})
   * @return this builder
   */
  JobBuilder withBackoff(BackoffPolicy policy, Duration param);

  /**
   * Sets the maximum number of retry attempts (must be &gt;= 0).
   *
   * <p>The setting also applies to the job's chain steps and workflow branches.
   *
   * @param retries the maximum number of retry attempts; {@code 0} disables retries
   * @return this builder
   */
  JobBuilder withMaxRetries(int retries);

  /**
   * Adds a string parameter accessible via {@link JobContext#param}.
   *
   * @param key parameter name; ignored when null or blank
   * @param value parameter value; ignored when null
   * @return this builder
   */
  JobBuilder withParam(String key, String value);

  /**
   * Sets the job execution priority.
   *
   * <p>The setting also applies to the job's chain steps and workflow branches.
   *
   * @param priority execution priority for this job
   * @return this builder
   */
  JobBuilder withPriority(JobPriority priority);

  /**
   * Adds tags to the job. Null and blank values are ignored. Other values follow {@link
   * KeyRule#TAG}.
   *
   * @param tags tags to associate with the job
   * @return this builder
   */
  JobBuilder withTags(String... tags);

  /**
   * Sets the maximum execution duration before the job is timed out and marked failed.
   *
   * <p>The setting also applies to the job's chain steps and workflow branches.
   *
   * @param timeout maximum execution duration; null clears the per-job timeout
   * @return this builder
   */
  JobBuilder withTimeout(Duration timeout);

  /**
   * Opts this job in to payload encryption at rest, covering every protected surface of the job
   * (its arguments, parameter values, result, callback payloads, and any signal or
   * workflow-condition payload).
   *
   * <p>The opt-in is one-way: there is no per-job opt-out. A deployment can instead opt every job
   * in with the global encryption switch on {@code RatchetOptions}; this method is the per-job
   * equivalent. Either way, encryption only takes effect when the deployment has a {@code
   * PayloadEncryption} engine and a {@code KeyProvider} installed — without them an opted-in job
   * fails the node at startup rather than persisting unprotected data it was asked to encrypt.
   *
   * <p>Reads do not consult this flag: decryption is driven by the envelope marker the framework
   * writes around each ciphertext, so a value written before the opt-in (legacy plaintext) and a
   * value written after it coexist and round-trip correctly.
   *
   * @return this builder
   */
  @Incubating
  JobBuilder withEncryptedPayload();

  /**
   * Returns the success callback, or {@code null} if not configured.
   *
   * @return the configured success callback, or {@code null}
   */
  SerializableConsumer<JobContext> onSuccess();

  /**
   * Returns the immutable job options for this builder.
   *
   * @return the current immutable {@link JobOptions} snapshot
   */
  JobOptions opts();

  /**
   * Returns the job parameters. The map is unmodifiable.
   *
   * @return an unmodifiable view of the configured parameter map
   */
  Map<String, String> params();

  /**
   * Returns the normalized job tags. The list is unmodifiable.
   *
   * @return an unmodifiable view of the configured tags
   */
  List<String> tags();

  /**
   * Returns the task payload configured for this builder.
   *
   * @return the configured task
   */
  SerializableCheckedRunnable task();

  /**
   * Returns conditional workflow branches. The list is unmodifiable.
   *
   * @return an unmodifiable view of the configured workflow branches
   */
  List<WorkflowBranch> workflowBranches();

  /**
   * Returns the resource name, or {@code null} if no resource permit is required.
   *
   * @return the configured resource name, or {@code null}
   */
  String resourceName();

  /**
   * Returns {@code true} when this job should wake the poller immediately after persistence.
   *
   * @return {@code true} when immediate poller wakeup is requested
   */
  boolean isImmediate();
}
