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

import java.io.Serializable;
import java.time.Duration;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Consumer;
import run.ratchet.api.event.JobRetryingEvent;
import run.ratchet.api.event.JobsBulkRetriedEvent;
import run.ratchet.api.exception.DuplicateBusinessKeyException;
import run.ratchet.api.exception.JobAuthorizationException;
import run.ratchet.spi.JobAuthorizationPolicy;

/**
 * Primary entry point for scheduling background jobs.
 *
 * <p>Implementations provide job creation, batch processing, recurring scheduling, and job
 * replacement capabilities.
 *
 * <h2>Transaction contract</h2>
 *
 * <p>This interface intentionally does not carry a type-level transaction annotation.
 * Implementations MUST honour the per-method transaction attribute documented on each method below.
 * The attribute values follow Jakarta Transactions semantics ({@code REQUIRED}, {@code
 * REQUIRES_NEW}, {@code SUPPORTS}, {@code NOT_SUPPORTED}):
 *
 * <ul>
 *   <li><b>{@code REQUIRED}</b> — the operation MUST execute within a transaction. Implementations
 *       MUST enter a new transaction if the caller has none and MUST join the caller's transaction
 *       if one is active.
 *   <li><b>{@code SUPPORTS}</b> — the operation MUST NOT start a transaction. Implementations MUST
 *       join the caller's transaction if one is active, and MUST proceed without one otherwise.
 *       Persistence is deferred to a subsequent {@code REQUIRED} call (typically on a returned
 *       builder).
 *   <li><b>{@code NOT_SUPPORTED}</b> — the operation MUST NOT participate in any transaction. The
 *       operation is purely in-memory and MUST NOT be rolled back by a surrounding transaction.
 * </ul>
 *
 * <p>For implementations backed by a non-JTA {@code JobStore} (for example, document stores without
 * XA support), the store's own atomicity guarantee substitutes for JTA {@code REQUIRED} on its
 * compound operations. Such implementations MUST document which operations are atomic at the store
 * level and which are best-effort.
 *
 * <h2>Security context capture</h2>
 *
 * <p>Implementations MUST capture the caller principal at job creation when one is available from
 * the implementation's configured caller-principal resolution sources and store it on the job
 * entity. When no source provides a principal, implementations MUST store null. A null capture
 * means no principal was captured, such as a background or system-initiated submission; Ratchet
 * does not invent a literal system principal. The captured principal MUST be immutable once set —
 * subsequent job mutations (status transitions, retries, rescheduling) MUST NOT overwrite the
 * original capture.
 *
 * <p>Authorization is delegated to the {@link run.ratchet.spi.JobAuthorizationPolicy} SPI. The
 * default reference implementation ({@code PermitAllJobAuthorizationPolicy}) permits all
 * operations. Integrators override via a CDI {@code @Alternative @Priority(APPLICATION)} bean.
 * Note: {@code cancelJobsByTag}, {@code cancelRecurringJobsByTag}, and {@code
 * cancelRecurringJobByBusinessKey} are not subject to per-job authorization; use {@link
 * #cancelJob(UUID)} for authorization-gated single-job cancellation.
 *
 * <p>The RI verifies these contracts through its Jakarta transaction TCK tests.
 *
 * <p>Key lookups are inherited from the stable {@link BusinessKeyLookup} and {@link
 * IdempotencyKeyLookup}, and the resource-limit methods from the stable {@link ResourceLimits}.
 *
 * @since 0.1
 */
@Incubating
public interface JobSchedulerService
    extends BusinessKeyLookup, IdempotencyKeyLookup, ResourceLimits {
  /**
   * Deletes a sealed partition set. Policies may receive an archived latest batch id.
   *
   * @return false for an unknown key
   * @throws IllegalStateException if the latest generation is not sealed
   */
  @Incubating
  boolean deletePartitionSet(String partitionKey);

  /**
   * Starts a fluent builder for a job to execute immediately (zero delay). The returned builder is
   * a factory; no persistence occurs until the builder's {@code submit()} method is invoked.
   *
   * <p><b>Transaction attribute:</b> {@code SUPPORTS}. Implementations MUST NOT open a transaction
   * on the builder-creation call. The builder's terminal {@code submit()} call is {@code REQUIRED}.
   */
  JobBuilder enqueue(SerializableCheckedRunnable task);

  /**
   * Submits a job for immediate execution and returns its handle. Equivalent to {@code
   * enqueue(task).immediate().submit()}.
   *
   * <p><b>Transaction attribute:</b> {@code REQUIRED}. Implementations MUST persist the job within
   * a transaction.
   */
  default JobHandle enqueueNow(SerializableCheckedRunnable task) {
    return enqueue(task).immediate().submit();
  }

  /**
   * Starts a fluent builder for a job to execute after the specified delay. The returned builder is
   * a factory; no persistence occurs until {@code submit()} is invoked on the builder.
   *
   * <p><b>Transaction attribute:</b> {@code SUPPORTS}.
   */
  JobBuilder schedule(Duration delay, SerializableCheckedRunnable task);

  /**
   * Starts a fluent builder for a batch of related jobs. No persistence occurs until {@code
   * submit()} is invoked on the builder.
   *
   * <p><b>Transaction attribute:</b> {@code SUPPORTS}.
   */
  BatchBuilder enqueueBatch(String name);

  /**
   * Starts a fluent builder for a streaming batch. No persistence occurs until {@code submit()} is
   * invoked on the builder.
   *
   * <p><b>Transaction attribute:</b> {@code SUPPORTS}.
   */
  <T extends Serializable> StreamingBatchBuilder<T> streamingBatch(String name);

  /**
   * Starts a fluent builder for a recurring job. No persistence occurs until {@code submit()} is
   * invoked on the builder.
   *
   * <p><b>Transaction attribute:</b> {@code SUPPORTS}.
   */
  RecurringJobBuilder scheduleRecurring(String cron, ZoneId zone, SerializableCheckedRunnable task);

  /**
   * Convenience overload that schedules a recurring job in UTC. Equivalent to {@code
   * scheduleRecurring(cron, ZoneOffset.UTC, task)}.
   *
   * <p><b>Transaction attribute:</b> {@code SUPPORTS}.
   */
  default RecurringJobBuilder scheduleRecurringUtc(String cron, SerializableCheckedRunnable task) {
    return scheduleRecurring(cron, ZoneOffset.UTC, task);
  }

  /**
   * Replaces an existing job with a new one.
   *
   * <p><b>Transaction attribute:</b> {@code REQUIRED}. The existence check, the submission of the
   * replacement, and the cancellation of the old job MUST execute within a single transaction.
   * Authorization is checked against the old job using the same per-job cancellation policy as
   * {@link #cancelJob(UUID)} before the replacement is submitted.
   *
   * <p>Unlike {@link #cancelJob(UUID)}, which returns {@code false} for a missing or terminal job,
   * this method fails loud: replacing a job that does not exist throws rather than returning a
   * no-op handle.
   *
   * <p>A live old job is cancelled as {@link #cancelJob(UUID)} cancels it: a RUNNING body is asked
   * to stop and keeps its business key held until it ends, the chain and workflow steps that wait
   * on the old job are cancelled, and a batch parent's batch is cancelled. The replacement has no
   * business key, so the hold never blocks it.
   *
   * @param jobId UUIDv7 job id of the job to replace
   * @param delay delay before the replacement job becomes eligible to run
   * @param newTask task to execute for the replacement job
   * @param opts optional job options to apply to the replacement; {@code null} uses implementation
   *     defaults
   * @return handle for the newly submitted replacement job
   * @throws IllegalStateException if the stored job data cannot be read
   * @throws IllegalArgumentException if no job exists for {@code jobId}
   * @throws JobAuthorizationException if the caller is not permitted to cancel the job being
   *     replaced under the per-job cancellation policy
   */
  JobHandle replace(
      UUID jobId, Duration delay, SerializableCheckedRunnable newTask, JobOptions opts);

  /**
   * Cancels a job by its ID.
   *
   * <p>A PENDING, PAUSED or WAITING job moves straight to CANCELED. A RUNNING job moves to CANCELED
   * and its body is asked to stop: {@link JobContext#isCancellationRequested()} turns true right
   * after the cancel commits when the cancel runs on the node that runs the job, and within about
   * ten seconds otherwise. Ratchet does not interrupt the worker thread. A body that never checks
   * runs until it returns or its timeout deadline interrupts it, and its result is discarded. A
   * body that stops by throwing ends the attempt as CANCELED, with no retry, no DLQ entry and no
   * {@code onFailure} callback.
   *
   * <p>If a RUNNING job has a business key, the key stays held until the body ends, so a new job
   * with the same key cannot run alongside the old body. While the key is held, {@link
   * BusinessKeyLookup#findBusinessKeyHolder} returns the cancelled job with status CANCELED and
   * {@link JobBuilder#submit()} throws {@link DuplicateBusinessKeyException}. The worker releases
   * the key when the body ends. If that store call fails, or the worker thread is interrupted again
   * after the body ends, a scheduler thread retries the release every 5 seconds for up to 5
   * minutes. If the node that ran the body dies, another node's orphan scan releases its holds, and
   * a node releases its own holds when it starts. The orphan scan also deletes a hold on its first
   * run after the hold's limit: the cancel time plus the job's timeout (or {@code
   * ratchet.timeout.default-sla-seconds}), plus {@code ratchet.node.orphan-grace-seconds}, plus
   * {@code ratchet.node.orphan-scan-interval-seconds}. A job that fails by a hard timeout does not
   * hold its key.
   *
   * <p>Cancelling a job also cancels the chain and workflow steps that wait on it, and cancelling a
   * batch parent cancels the rest of its batch. A step that has just started is cancelled as a
   * RUNNING job and keeps its business key held until its body ends. Its body is asked to stop
   * within about ten seconds, and no {@code JobCancelledEvent} is published for the step. Jobs in
   * terminal states (SUCCEEDED, FAILED, CANCELED) cannot be canceled.
   *
   * <p><b>Transaction attribute:</b> {@code REQUIRED}.
   *
   * @param jobId UUIDv7 job id
   * @return true if the job was successfully canceled, false if the job was not found or already in
   *     a terminal state
   */
  boolean cancelJob(UUID jobId);

  /**
   * Registers a programmatic event listener that receives all scheduler events.
   *
   * <p>For type-safe event observation, use CDI {@code @Observes} with specific event types
   * instead. This method is intended for non-CDI contexts or when receiving all events is desired.
   *
   * <p><b>Synchronous dispatch — latency warning.</b> Listeners are invoked synchronously on the
   * publishing thread, which is typically the job execution thread. A slow listener creates
   * unbounded latency on the job hot path and can stall the scheduler. For scheduler state-change
   * events raised inside a transaction, the listener runs synchronously <em>after</em> that
   * transaction commits, so a rollback suppresses the event and a listener cannot roll the source
   * transaction back. (When no transaction is active, dispatch is immediate.) Any listener that
   * does heavyweight work (I/O, network calls, cross-system notifications) MUST offload to its own
   * thread pool. CDI observers of these events are delivered on this same synchronous, after-commit
   * path, so the same rule applies to them; an {@code @ObservesAsync} observer is never notified.
   * See the {@code run.ratchet.api.event} package documentation for the full observation contract.
   *
   * <p>Event types delivered:
   *
   * <ul>
   *   <li><b>Job lifecycle:</b> {@code JobStartedEvent}, {@code JobCompletedEvent}, {@code
   *       JobFailedEvent}, {@code JobCancelledEvent}, {@code JobsBulkCancelledEvent}, {@code
   *       JobPausedEvent}, {@code JobResumedEvent}, {@code JobRetryingEvent}, {@code
   *       JobsBulkRetriedEvent}, {@code JobExecutionTimedOutEvent}
   *   <li><b>Batch:</b> {@code BatchCompletingEvent}, {@code BatchCompletedEvent}
   *   <li><b>Chain/Workflow:</b> {@code ChainStartedEvent}, {@code ChainCompletedEvent}, {@code
   *       ChainFailedEvent}, {@code WorkflowBranchTriggeredEvent}
   *   <li><b>Signals:</b> {@code JobSignalWaitingEvent}, {@code JobSignaledEvent}, {@code
   *       JobsBulkSignaledEvent}, {@code JobSignalTimedOutEvent}
   *   <li><b>Observability:</b> {@code JobDlqEvent}, {@code JobCallbackFailedEvent}
   * </ul>
   *
   * <p><b>Transaction attribute:</b> {@code NOT_SUPPORTED}. Listener registration is an in-memory
   * operation and MUST NOT participate in a transaction.
   *
   * <p>With ratchet.events.durable=true (environment variable RATCHET_EVENTS_DURABLE),
   * JobCompletedEvent, JobFailedEvent, and JobDlqEvent are persisted with terminal state and
   * delivered at least once. Delivery can be late and can come from another node after a crash;
   * recovery latency is up to the orphan scan interval plus orphan grace. A local listener slower
   * than the grace can overlap relay delivery. Deduplicate on getEventId(); it implies no ordering.
   * Delivery counts as complete when publishing returns. Listeners must not throw and should hand
   * slow or failing work to a job. Other events remain at most once. Durable mode requires
   * EventOutboxStore, LockStore, and a scheduled executor; startup fails if any is missing.
   *
   * @param listener a consumer that receives all scheduler events
   */
  void addEventListener(Consumer<Object> listener);

  /**
   * Removes a previously registered event listener.
   *
   * <p><b>Transaction attribute:</b> {@code NOT_SUPPORTED}.
   */
  void removeEventListener(Consumer<Object> listener);

  /**
   * Pauses a job, preventing it from being picked up for execution.
   *
   * <p>Only PENDING jobs can be paused. The job's previous status is recorded so it can be restored
   * on resume. Jobs in RUNNING, WAITING, or terminal states cannot be paused.
   *
   * <p>Idempotent: pausing an already-PAUSED job returns {@code true} without error.
   *
   * <p><b>Transaction attribute:</b> {@code REQUIRED}.
   *
   * @param jobId UUIDv7 job id
   * @return true if the job was paused or was already paused, false if the job was not found or in
   *     an incompatible state (RUNNING, WAITING, SUCCEEDED, FAILED, CANCELED)
   */
  boolean pauseJob(UUID jobId);

  /**
   * Resumes a paused job, making it eligible for execution again.
   *
   * <p>Resuming a previously PENDING job makes it eligible for polling again.
   *
   * <p>Idempotent: resuming a non-paused job returns {@code false} without error.
   *
   * <p><b>Transaction attribute:</b> {@code REQUIRED}.
   *
   * @param jobId UUIDv7 job id
   * @return true if the job was resumed, false if the job was not found or not in PAUSED state
   * @throws IllegalStateException if the job was paused from a status that this version does not
   *     know, which a newer version can store during a rolling upgrade; the job stays PAUSED
   */
  boolean resumeJob(UUID jobId);

  /**
   * Retries a failed job by resetting it to PENDING status.
   *
   * <p>This is the primary mechanism for manual retry of jobs in the Dead Letter Queue. The job's
   * attempt counter is reset to 0, error information is cleared, and scheduled time is set to now
   * so the job becomes immediately eligible for execution.
   *
   * <p>Only FAILED jobs can be retried. Jobs in other states return {@code false}.
   *
   * <p><b>Transaction attribute:</b> {@code REQUIRED}.
   *
   * @param jobId UUIDv7 job id
   * @return true if the job was successfully reset to PENDING, false if not found or not FAILED
   */
  boolean retryJob(UUID jobId);

  /**
   * Retries a bounded set of failed jobs selected by {@code filter}.
   *
   * <p>The filter is intersected with {@link JobStatus#FAILED}; an explicit status set that does
   * not contain {@code FAILED} therefore matches nothing. Archived rows are never eligible because
   * the archive does not retain the executable payload needed for another attempt. All other {@link
   * JobFilter} criteria and ordering are honored by the backing store.
   *
   * <p>The operation resets each selected job exactly as {@link #retryJob(UUID)} does: status
   * becomes {@code PENDING}, attempts and error information are cleared, and scheduled time becomes
   * now. Implementations MUST select and reset the batch atomically. SQL stores use set-based
   * statements in one transaction; document stores use one transaction around the bounded selection
   * and bulk update. If a selected business key cannot be re-reserved, the entire call fails and no
   * selected job is retried.
   *
   * <p>To prevent an accidentally unbounded recovery transaction, {@code limit} must be between 1
   * and 1000 inclusive. Repeat the call to drain a larger incident in bounded batches.
   *
   * <p>Like {@link #cancelJobsByTag(String)}, this administrative bulk operation is not subject to
   * per-job {@link JobAuthorizationPolicy} checks. Use {@link #retryJob(UUID)} when per-job
   * authorization is required. A successful call publishes at most one {@link
   * JobsBulkRetriedEvent}, not one {@link JobRetryingEvent} per selected job, and issues one
   * scheduler wakeup.
   *
   * <p><b>Transaction attribute:</b> {@code REQUIRED}.
   *
   * @param filter selection criteria; never {@code null}
   * @param limit maximum jobs to retry, from 1 through 1000
   * @return number of failed jobs reset to {@code PENDING}
   * @throws IllegalArgumentException if {@code limit} is outside 1 through 1000
   * @throws NullPointerException if {@code filter} is {@code null}
   * @throws UnsupportedOperationException if the scheduler does not provide bulk recovery
   */
  default int retryJobs(JobFilter filter, int limit) {
    Objects.requireNonNull(filter, "filter");
    if (limit < 1 || limit > 1000) {
      throw new IllegalArgumentException("limit must be between 1 and 1000");
    }
    throw new UnsupportedOperationException("Bulk job retry is not supported by this scheduler");
  }

  /**
   * Delivers a signal to the specific WAITING job identified by {@code jobId}, transitioning it to
   * PENDING so it can be picked up for execution.
   *
   * <p>Idempotent: if the job is already in a non-WAITING state (including terminal states), this
   * method returns {@code 0} without modifying the job.
   *
   * <p><b>Payload round-trip contract.</b> The payload is serialized to JSON via the configured
   * {@code PayloadSerializer} and stored on the job entity. Any {@link Serializable} is accepted
   * here without validation, but only its JSON structure is retained — its concrete Java type is
   * not. The executing task therefore observes the payload through {@link
   * JobContext#signalPayload(Class)} in its JSON-native form: a {@code String}, a {@link Number}
   * (typically a {@code java.math.BigDecimal} under the default JSON-B serializer), a {@code
   * Boolean}, a {@code List}, or a {@code Map}. Request one of those types, not the original
   * concrete class.
   *
   * <p>Delivering a value whose JSON does not map back to the type the job requests — a custom
   * bean, for example — is accepted at write time and fails only later, as a {@link
   * ClassCastException} thrown from {@code signalPayload(Class)} inside the running job. This
   * deferred, read-side failure is a deliberate choice: it mirrors how JSON-B serializes an
   * arbitrary {@code Object}, and the producer and consumer of a durable signal are decoupled in
   * time. When the executing code needs structured typed access, deliver a {@link SignalDecision} —
   * whose {@code outcome} and {@code rejectionReason} round-trip as declared — or shape the payload
   * as JSON-native values up front. (A {@code SignalDecision}'s own inner payload carries the same
   * JSON-native-only limitation; see {@link SignalDecision#payload(Class)}.)
   *
   * <p>Subject to {@link run.ratchet.spi.JobAuthorizationPolicy#checkDeliverSignal(UUID, String,
   * String)}.
   *
   * <p><b>Transaction attribute:</b> {@code REQUIRED}.
   *
   * @param jobId UUIDv7 job id of the WAITING job
   * @param payload optional payload to pass to the executing job; may be null
   * @return 1 if the job was unblocked, 0 if the job was not found, not in WAITING state, or signal
   *     support is not configured
   */
  int deliverSignal(UUID jobId, @Nullable Serializable payload);

  /**
   * Delivers a structured approval/rejection decision to the specific WAITING job identified by
   * {@code jobId}, transitioning it to PENDING so job code can consume the decision through {@link
   * JobContext#signalPayload(Class)}.
   *
   * <p>Idempotent: if the job is already in a non-WAITING state (including terminal states), this
   * method returns {@code 0} without modifying the job.
   *
   * <p>Subject to {@link run.ratchet.spi.JobAuthorizationPolicy#checkDeliverSignal(UUID, String,
   * String)}.
   *
   * <p><b>Transaction attribute:</b> {@code REQUIRED}.
   *
   * @param jobId UUIDv7 job id of the WAITING job
   * @param decision decision payload; must not be null
   * @return 1 if the job was unblocked, 0 if the job was not found, not in WAITING state, or signal
   *     support is not configured
   */
  int deliverSignal(UUID jobId, SignalDecision decision);

  /**
   * Delivers a signal to all WAITING jobs whose {@code signalKey} matches, transitioning each to
   * PENDING.
   *
   * <p>This is an atomic bulk operation: stores MUST implement it as a single UPDATE WHERE {@code
   * signal_key = ? AND status = 'WAITING'} (SQL) or equivalent {@code updateMany} within a session
   * transaction (MongoDB) to prevent duplicate-delivery races.
   *
   * <p>Idempotent: jobs already past WAITING are not affected and do not count toward the return
   * value.
   *
   * <p>The payload round-trip contract is identical to {@link #deliverSignal(UUID, Serializable)}:
   * the value is retained as its JSON structure only and observed by each unblocked job in its
   * JSON-native form.
   *
   * <p>Subject to {@link run.ratchet.spi.JobAuthorizationPolicy#checkDeliverSignal(String,
   * String)}. Because this is an atomic bulk operation, the policy receives the signal key rather
   * than per-job owner principals.
   *
   * <p><b>Transaction attribute:</b> {@code REQUIRED}.
   *
   * @param signalKey the named signal to broadcast. Surrounding whitespace is stripped. Use
   *     delivery by job ID for an older wait with surrounding whitespace in its stored key.
   * @param payload optional payload delivered to every unblocked job; may be null
   * @return the number of jobs transitioned from WAITING to PENDING, or 0 if no jobs were waiting
   *     or signal support is not configured
   */
  int deliverSignal(String signalKey, @Nullable Serializable payload);

  /**
   * Delivers a structured approval/rejection decision to all WAITING jobs whose {@code signalKey}
   * matches, transitioning each to PENDING.
   *
   * <p>Subject to {@link run.ratchet.spi.JobAuthorizationPolicy#checkDeliverSignal(String,
   * String)}. Because this is an atomic bulk operation, the policy receives the signal key rather
   * than per-job owner principals.
   *
   * <p><b>Transaction attribute:</b> {@code REQUIRED}.
   *
   * @param signalKey the named signal to broadcast. Surrounding whitespace is stripped. Use
   *     delivery by job ID for an older wait with surrounding whitespace in its stored key.
   * @param decision decision payload; must not be null
   * @return the number of jobs transitioned from WAITING to PENDING, or 0 if no jobs were waiting
   *     or signal support is not configured
   */
  int deliverSignal(String signalKey, SignalDecision decision);

  /**
   * Cancels all active non-recurring jobs associated with the specified tag.
   *
   * <p>Affects only jobs in {@link JobStatus#PENDING}, {@link JobStatus#PAUSED}, and {@link
   * JobStatus#WAITING} states. Jobs in {@link JobStatus#RUNNING} state are not affected; the
   * executor observes their natural termination. Recurring jobs are not affected — use {@link
   * #cancelRecurringJobsByTag(String)} for that.
   *
   * <p>This is a coordination primitive (kill-switch / batch teardown) rather than preemption.
   * Implementations MUST execute as a single bulk operation per call (one statement per affected
   * table on SQL stores, {@code updateMany} on document stores) — not as a per-row loop.
   *
   * <p>Implementations MUST publish exactly one {@link
   * run.ratchet.api.event.JobsBulkCancelledEvent} per call when the returned count is greater than
   * zero, with the matching {@code (tag, count)}, unless the node stops after the commit and before
   * delivery. No per-job {@code JobCancelledEvent} is fired for jobs cancelled by this method.
   *
   * <p>Not subject to per-job {@link run.ratchet.spi.JobAuthorizationPolicy} authorization; use
   * {@link #cancelJob(UUID)} for authorization-gated single-job cancellation.
   *
   * <p><b>Transaction attribute:</b> {@code REQUIRED}.
   *
   * @param tag the tag identifying jobs to cancel
   * @return the number of jobs cancelled
   */
  int cancelJobsByTag(String tag);

  /**
   * Cancels all recurring jobs associated with the specified tag.
   *
   * <p>Implementations MUST execute as a single bulk operation per call.
   *
   * <p>Implementations MUST publish exactly one {@link
   * run.ratchet.api.event.JobsBulkCancelledEvent} per call when the returned count is greater than
   * zero, with the matching {@code (tag, count)}, unless the node stops after the commit and before
   * delivery.
   *
   * <p><b>Transaction attribute:</b> {@code REQUIRED}.
   *
   * @param tag the tag identifying recurring jobs to cancel
   * @return the number of jobs canceled
   */
  int cancelRecurringJobsByTag(String tag);

  /**
   * Cancels the active recurring job with the specified business key.
   *
   * <p>This is the primary mechanism for replacing a recurring job definition during redeployment.
   * Only jobs in active states (PENDING, RUNNING, PAUSED) with matching business key and recurring
   * job type are affected.
   *
   * <p><b>Transaction attribute:</b> {@code REQUIRED}.
   *
   * @param businessKey the business key identifying the recurring job to cancel. Surrounding
   *     whitespace is trimmed as on submission.
   * @return the number of jobs canceled (0 or 1, since business keys are active-unique)
   */
  int cancelRecurringJobByBusinessKey(String businessKey);
}
