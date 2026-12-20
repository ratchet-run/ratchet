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
package run.ratchet.tck.store;

import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.opentest4j.TestAbortedException;
import run.ratchet.api.NodeTagFilter;
import run.ratchet.api.exception.RatchetOptimisticLockException;
import run.ratchet.store.entity.BatchEntity;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.spi.ArchiveStore;
import run.ratchet.store.spi.BatchStore;
import run.ratchet.store.spi.ClaimExecutionAuditStore;
import run.ratchet.store.spi.EventOutboxStore;
import run.ratchet.store.spi.JobAnalyticsStore;
import run.ratchet.store.spi.JobAuditStore;
import run.ratchet.store.spi.JobPropertyStore;
import run.ratchet.store.spi.JobQueryStore;
import run.ratchet.store.spi.JobStateStore;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.spi.LockStore;
import run.ratchet.store.spi.PartitionStore;
import run.ratchet.store.spi.RecurringClaim;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.store.spi.ResourcePermitStore;
import run.ratchet.store.spi.SignalStore;
import run.ratchet.store.spi.TransactionalCompletionStore;
import run.ratchet.store.spi.WorkflowConditionStore;

/**
 * Fixture contract implemented by concrete TCK suites.
 *
 * <p>Implementors provide a fully configured {@link JobStore} plus factory methods that create
 * valid entities for the target database and persistence stack.
 */
public interface JobStoreContractFixture {

  /**
   * Returns the {@link JobStore} under test.
   *
   * @return non-null store instance.
   * @apiNote The returned store MUST be wrapped in the implementor's transactional boundary so
   *     mutations performed inside contract methods are persisted and visible to subsequent {@link
   *     #cleanupStore()} calls. Each invocation MAY return the same instance — contracts do not
   *     assume per-call fresh stores.
   */
  JobStore store();

  /**
   * Returns the store viewed as an optional capability, resolved through {@link
   * JobStore#capability}. A capability contract calls the matching accessor for its capability
   * methods (core lifecycle methods still go through {@link #store()}). When the store under test
   * does not advertise the capability the accessor throws — the conditional-conformance harness is
   * responsible for not running a capability's contract against a store that lacks it.
   */
  private <T> T capabilityView(Class<T> type) {
    return store()
        .capability(type)
        .orElseThrow(
            () ->
                // Abort (not fail): a store that does not advertise this optional capability makes
                // the capability's contract not-applicable. JUnit reports the test as skipped, and
                // the conformance report records it as N/A rather than MISSING.
                new TestAbortedException(
                    "store under test does not advertise the "
                        + type.getSimpleName()
                        + " capability — capability contract skipped (N/A)"));
  }

  default RecurringJobStore recurringStore() {
    return capabilityView(RecurringJobStore.class);
  }

  default List<RecurringClaim> claimDueMasters(int limit, String nodeId, NodeTagFilter tagFilter) {
    return recurringStore()
        .claimRecurringExecutions(limit, nodeId, tagFilter, Set.of(), null, master -> true)
        .claims();
  }

  default EventOutboxStore eventOutboxStore() {
    return capabilityView(EventOutboxStore.class);
  }

  default TransactionalCompletionStore transactionalCompletionStore() {
    return capabilityView(TransactionalCompletionStore.class);
  }

  /** Probe-backed optional partition capability. */
  default PartitionStore partitionStore() {
    return capabilityView(PartitionStore.class);
  }

  default BatchStore batchStore() {
    return capabilityView(BatchStore.class);
  }

  default WorkflowConditionStore workflowConditionStore() {
    return capabilityView(WorkflowConditionStore.class);
  }

  default SignalStore signalStore() {
    return capabilityView(SignalStore.class);
  }

  default ResourcePermitStore resourcePermitStore() {
    return capabilityView(ResourcePermitStore.class);
  }

  default LockStore lockStore() {
    return capabilityView(LockStore.class);
  }

  default ArchiveStore archiveStore() {
    return capabilityView(ArchiveStore.class);
  }

  default JobQueryStore queryStore() {
    return capabilityView(JobQueryStore.class);
  }

  default JobAnalyticsStore analyticsStore() {
    return capabilityView(JobAnalyticsStore.class);
  }

  default JobAuditStore auditStore() {
    return capabilityView(JobAuditStore.class);
  }

  default ClaimExecutionAuditStore claimExecutionAuditStore() {
    return capabilityView(ClaimExecutionAuditStore.class);
  }

  default JobStateStore stateStore() {
    return capabilityView(JobStateStore.class);
  }

  default JobPropertyStore propertyStore() {
    return capabilityView(JobPropertyStore.class);
  }

  /**
   * Builds a new {@link JobEntity} in {@code PENDING} status, ready to {@link #persist(JobEntity)}.
   *
   * @return non-null transient {@link JobEntity}.
   * @apiNote Implementations MUST populate every NOT-NULL column required by the target database
   *     schema (typically: id, status, attempts, scheduled time, payload, priority, job type,
   *     created/updated timestamps). The contract suite relies on the returned entity being
   *     immediately persistable without further mutation.
   */
  JobEntity newPendingJob();

  /**
   * Builds a new batch-parent {@link JobEntity} ready for {@link #persist(JobEntity)}.
   *
   * @return non-null transient batch-parent {@link JobEntity}.
   * @apiNote Same field-population obligations as {@link #newPendingJob()}, plus the batch metadata
   *     (batch id, expected child count, completion fields) that the batch-store contracts require.
   */
  JobEntity newBatchParentJob();

  /**
   * Removes all rows the contract tests may have created so the next test starts on a clean store.
   *
   * @apiNote Cleanup MUST cover every persistence surface touched by the suite — at minimum the job
   *     queue, batch metadata, terminal/archive tables, lock state, and any signal-delivery
   *     records. Failing to truncate all surfaces produces leaky tests where prior runs surface as
   *     phantom rows.
   */
  void cleanupStore();

  default JobEntity newPendingJob(String... tags) {
    JobEntity job = newPendingJob();
    if (tags.length > 0) {
      job.setTags(new ArrayList<>(Arrays.asList(tags)));
    }
    return job;
  }

  /**
   * Runs work in one owner transaction at a snapshot isolation level above the store's default
   * (PostgreSQL REPEATABLE READ, Oracle SERIALIZABLE, SQL Server SNAPSHOT, MySQL REPEATABLE READ),
   * then commits. Stores that run the transactional completion contract must override it.
   */
  default void inOwnerTransactionAtSnapshotIsolation(Runnable work) {
    throw new AssertionError(
        "Override inOwnerTransactionAtSnapshotIsolation(Runnable) on this contract class");
  }

  /**
   * Runs work in one store transaction that nested store calls join, then commits.
   *
   * <p>A store whose create joins the caller's transaction must override this and {@link
   * #supportsOwnerTransaction()}. Otherwise the business-key reservation contract skips its
   * owner-transaction tests. This default fails when {@link #supportsOwnerTransaction()} returns
   * true, because running the work without a shared transaction would make those tests pass without
   * testing anything.
   */
  default void inOwnerTransaction(Runnable work) {
    if (supportsOwnerTransaction()) {
      throw new IllegalStateException(
          "supportsOwnerTransaction() is true, so override inOwnerTransaction(Runnable) too");
    }
    work.run();
  }

  /**
   * Whether the owner transaction stays open across nested store calls.
   *
   * <p>A store whose create joins the caller's transaction must override this and {@link
   * #inOwnerTransaction(Runnable)}. Otherwise the business-key reservation contract skips its
   * owner-transaction tests.
   */
  default boolean supportsOwnerTransaction() {
    return false;
  }

  /**
   * Returns the database session id used by the current owner transaction. Call inside {@link
   * #inOwnerTransaction(Runnable)}; returns null when the fixture cannot tell.
   */
  default Object ownerSessionId() {
    return null;
  }

  /**
   * Waits until session {@code waiter} is blocked on a lock held by session {@code holder}, using
   * ids from {@link #ownerSessionId()}. Returns false if the fixture cannot tell. Implementations
   * must fail with {@link AssertionError} if this is not observed within the timeout. Contract
   * tests that need this hook skip when it returns false.
   */
  default boolean awaitBlockedSession(Object waiter, Object holder, Duration timeout) {
    return false;
  }

  default JobEntity persist(JobEntity job) {
    return store().save(job);
  }

  /**
   * Asserts that saving {@code stale}, an entity read before another store write changed the job,
   * fails with {@link RatchetOptimisticLockException}.
   */
  default void assertStaleSaveRejected(JobEntity stale) {
    RuntimeException failure = assertThrows(RuntimeException.class, () -> store().save(stale));
    assertOptimisticLockFailure(failure);
  }

  /**
   * Asserts that {@code failure} or one of its causes is a {@link RatchetOptimisticLockException}.
   */
  default void assertOptimisticLockFailure(Throwable failure) {
    for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
      if (cause instanceof RatchetOptimisticLockException) {
        return;
      }
    }
    throw new AssertionError("Expected RatchetOptimisticLockException, got " + failure, failure);
  }

  default BatchEntity persistBatch(UUID batchId, int totalItems) {
    BatchEntity batch = new BatchEntity();
    batch.setId(batchId);
    batch.setTotalItems(totalItems);
    batch.setCompletedItems(0);
    batch.setFailedItems(0);
    batch.setCompletionProcessed(false);
    return batchStore().saveBatch(batch);
  }

  // false for MongoDB standalone
  default boolean supportsTransactionalRollback() {
    return true;
  }

  /** Returns true if the throwable represents this store's optimistic-lock failure. */
  default boolean isStaleWriteException(Throwable t) {
    return false;
  }

  /**
   * Returns true when the throwable or a cause is the database's serialization failure for a
   * snapshot that saw a concurrent change.
   */
  default boolean isSerializationFailure(Throwable t) {
    return false;
  }

  /** Counts store statements executed by the supplied work when the fixture supports it. */
  default int countStoreStatements(Runnable work) {
    throw new TestAbortedException("fixture cannot count store statements");
  }

  /**
   * Tries, on a separate connection and without waiting, to take an update lock on the job's queue
   * row. Returns true if another transaction's lock refused it, false if it was granted. The probe
   * always ends its own transaction. Stores without a SQL probe abort the test.
   */
  default boolean queueRowUpdateLockRefused(UUID jobId) {
    throw new TestAbortedException("No queue-row lock probe for this store");
  }
}
