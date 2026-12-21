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
package run.ratchet.ri.core.internal;

import jakarta.transaction.Transactional;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.jboss.logging.Logger;
import run.ratchet.api.JobStatus;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.event.ChainFailedEvent;
import run.ratchet.ri.core.CompletionReads;
import run.ratchet.spi.AfterCommitRegistrar;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobMetadata;
import run.ratchet.store.spi.JobBatchStatusStore;
import run.ratchet.store.spi.JobCrudStore;
import run.ratchet.store.spi.JobTerminalStore;

/**
 * Propagates success/failure through chained job dependencies.
 *
 * <p>Internal RI service. Public methods inherit the class-level Jakarta Transactions {@code
 * REQUIRED} behavior so chain state changes commit or roll back with the caller's scheduler
 * operation.
 */
@Transactional
public class ChainScheduler {

  /**
   * Sentinel timestamp that keeps chain jobs invisible to the poller until predecessors complete.
   */
  public static final Instant CHAIN_LOCK_TIME = Instant.parse("9999-12-31T23:59:59Z");

  /** Marks a locked parent claimed by recovery for cancellation. */
  public static final Instant RECOVERY_LOCK_TIME = CHAIN_LOCK_TIME.minusSeconds(1);

  static boolean isLocked(Instant scheduledTime) {
    return CHAIN_LOCK_TIME.equals(scheduledTime) || RECOVERY_LOCK_TIME.equals(scheduledTime);
  }

  private static final Logger log = Logger.getLogger(ChainScheduler.class);
  private static final int DEPENDANT_PAGE_SIZE = JobCrudStore.DEFAULT_PAGE_LIMIT;

  protected final JobCrudStore jobCrudStore;
  protected final JobTerminalStore jobTerminalStore;
  protected final InternalEventPublisher eventPublisher;
  private final Clock clock;
  private final JobBatchStatusStore jobBatchStatusStore;
  protected final RatchetOptions options;
  protected final AfterCommitRegistrar afterCommitRegistrar;

  protected ChainScheduler() {
    this.jobCrudStore = null;
    this.jobTerminalStore = null;
    this.eventPublisher = null;
    this.clock = null;
    this.jobBatchStatusStore = null;
    this.options = null;
    this.afterCommitRegistrar = null;
  }

  public ChainScheduler(
      JobCrudStore jobCrudStore,
      JobTerminalStore jobTerminalStore,
      JobBatchStatusStore jobBatchStatusStore,
      RatchetOptions options,
      Clock clock,
      InternalEventPublisher eventPublisher,
      AfterCommitRegistrar afterCommitRegistrar) {
    this.jobCrudStore = jobCrudStore;
    this.jobTerminalStore = jobTerminalStore;
    this.jobBatchStatusStore = jobBatchStatusStore;
    this.options = options != null ? options : RatchetOptions.defaults();
    this.clock = clock != null ? clock : Clock.systemUTC();
    this.eventPublisher = eventPublisher;
    this.afterCommitRegistrar = afterCommitRegistrar;
  }

  public void cancelChain(JobMetadata failed) {
    cancelChain(failed, Set.of());
  }

  protected void cancelChain(JobMetadata failed, Set<UUID> skippedDirectChildren) {
    Deque<UUID> stack = new ArrayDeque<>();
    stack.push(failed.getId());
    boolean canceled = false;

    while (!stack.isEmpty()) {
      UUID parentId = stack.pop();
      int offset = 0;
      while (true) {
        // Dependants are ordered by immutable created-at/id and include terminal rows, so
        // cancellation does not shift offsets. Discard batch children before loading another page.
        List<JobMetadata> children =
            jobCrudStore.findDependantMetadata(parentId, DEPENDANT_PAGE_SIZE, offset);
        for (JobMetadata child : children) {
          if (parentId.equals(failed.getId()) && skippedDirectChildren.contains(child.getId())) {
            continue;
          }
          if (failed.getJobType() == JobExecutionType.BATCH_PARENT
              && child.getJobType() == JobExecutionType.BATCH_CHILD) {
            continue;
          }
          JobStatus status = child.getStatus();
          if (status == JobStatus.PENDING
              || status == JobStatus.WAITING
              || (failed.getJobType() == JobExecutionType.BATCH_PARENT
                  && status == JobStatus.PAUSED)) {
            if (cancelDependant(child)) {
              log.warnf(
                  "Chain step %s canceled (ancestor failed %s)", child.getId(), failed.getId());
              canceled = true;
            }
          }
          stack.push(child.getId());
        }
        if (children.size() < DEPENDANT_PAGE_SIZE) {
          break;
        }
        offset += children.size();
      }
    }
    if (canceled || failed.getJobType() == JobExecutionType.CHAIN_STEP) {
      publishChainFailed(failed);
    }
  }

  /**
   * Cancels a dependant that had not started when it was loaded. If a worker has claimed it since,
   * the store keeps its business key until its body ends and the node tick asks the body to stop.
   */
  protected boolean cancelDependant(JobMetadata child) {
    return LiveJobCancellation.cancel(
            child.getId(),
            LiveJobCancellation.keyHeldUntil(child, clock.instant(), options),
            jobCrudStore,
            jobBatchStatusStore,
            jobTerminalStore)
        != null;
  }

  protected List<JobMetadata> findAllDependants(UUID parentId, CompletionReads reads) {
    List<JobMetadata> dependants = new ArrayList<>();
    int offset = 0;
    while (true) {
      List<JobMetadata> page = reads.findDependants(parentId, DEPENDANT_PAGE_SIZE, offset);
      dependants.addAll(page);
      if (page.size() < DEPENDANT_PAGE_SIZE) {
        return dependants;
      }
      offset += page.size();
    }
  }

  private void publishChainFailed(JobMetadata failed) {
    if (eventPublisher == null) {
      return;
    }
    // A cancelled job has no error of its own.
    String error = failed.getLastError();
    publishAfterCommit(
        new ChainFailedEvent(
            failed.getId(),
            failed.getBusinessKey(),
            failed.getRecurringMasterId(),
            failed.getPublicJobType(),
            failed.getPriority(),
            failed.getPickedBy(),
            findRootJobId(failed),
            error == null || error.isBlank() ? "Job was canceled" : error));
  }

  /**
   * Publishes a chain or workflow state-change event only after the surrounding transaction
   * commits. Subclasses use the same seam so branch events cannot escape a rolled-back chain
   * mutation.
   */
  protected void publishAfterCommit(Object event) {
    if (eventPublisher == null) {
      return;
    }
    Runnable publish = () -> eventPublisher.publish(event);
    AfterCommitActions.runOrWarn(afterCommitRegistrar, event.getClass().getSimpleName(), publish);
  }

  protected UUID findRootJobId(JobMetadata job) {
    return findRootJobId(job, CompletionReads.plain(jobCrudStore, null));
  }

  protected UUID findRootJobId(JobMetadata job, CompletionReads reads) {
    UUID rootId = job.getId();
    UUID parentId = job.getDependsOn();
    Set<UUID> seen = new HashSet<>();
    while (parentId != null && seen.add(parentId)) {
      JobMetadata parent = reads.findById(parentId).orElse(null);
      if (parent == null) {
        return parentId;
      }
      rootId = parent.getId();
      parentId = parent.getDependsOn();
    }
    return rootId;
  }
}
