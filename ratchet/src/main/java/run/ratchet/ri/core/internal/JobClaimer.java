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

import java.util.LinkedHashMap;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import org.jboss.logging.Logger;
import run.ratchet.api.NodeTagFilter;
import run.ratchet.api.Nullable;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.ri.core.JobTransaction;
import run.ratchet.store.dto.JobClaimDto;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.spi.ClaimSettlement;
import run.ratchet.store.spi.ExecutionTargetFilter;
import run.ratchet.store.spi.JobClaimStore;
import run.ratchet.store.spi.TransactionalCompletionStore;

/** Tracks undispatched claims across commits. Poller serializes all access through its ticks. */
final class JobClaimer {
  private static final Logger log = Logger.getLogger(JobClaimer.class);
  private final RepeatedFailureLog failures = new RepeatedFailureLog(log);
  private final LinkedHashMap<UUID, Long> pending = new LinkedHashMap<>();
  private final JobClaimStore store;
  private final JobTransaction transaction;
  private final @Nullable TransactionalCompletionStore completion;
  private boolean warnedNotJoined;

  JobClaimer(
      JobClaimStore store,
      JobTransaction transaction,
      @Nullable TransactionalCompletionStore completion) {
    this.store = store;
    this.transaction = transaction;
    this.completion = completion;
  }

  List<JobClaimDto> claim(
      JobExecutionType jobType,
      int limit,
      String nodeId,
      NodeTagFilter tagFilter,
      ExecutionTargetFilter executionTargetFilter) {
    if (completion == null) {
      return store.claimNextBatchOptimized(
          jobType, limit, nodeId, tagFilter, executionTargetFilter);
    }

    // A transaction manager can replace the exception from the callback during rollback.
    class Attempt implements Callable<List<JobClaimDto>> {
      private RuntimeException joinFailure;
      private RatchetTransientStoreException transientFailure;

      @Override
      public List<JobClaimDto> call() {
        try {
          completion.requireJoinedTransaction();
        } catch (RuntimeException failure) {
          joinFailure = failure;
          throw failure;
        }
        List<JobClaimDto> claims;
        try {
          claims =
              store.claimNextBatchOptimized(
                  jobType, limit, nodeId, tagFilter, executionTargetFilter);
        } catch (RatchetTransientStoreException failure) {
          transientFailure = failure;
          throw failure;
        }
        for (var claim : claims) pending.put(claim.id(), claim.claimSeq());
        return claims;
      }
    }
    var attempt = new Attempt();
    try {
      return transaction.run(attempt);
    } catch (Exception failure) {
      EngineScheduler.rethrowOutOfMemory(failure);
      if (attempt.joinFailure != null) {
        EngineScheduler.rethrowOutOfMemory(attempt.joinFailure);
        if (!warnedNotJoined) {
          warnedNotJoined = true;
          log.warn(
              "Store did not join the engine transaction. Lost claim commits cannot be recovered.",
              attempt.joinFailure);
        }
        return store.claimNextBatchOptimized(
            jobType, limit, nodeId, tagFilter, executionTargetFilter);
      }
      if (attempt.transientFailure != null) {
        if (attempt.transientFailure != failure) attempt.transientFailure.addSuppressed(failure);
        throw attempt.transientFailure;
      }
      if (failure instanceof RuntimeException runtime) throw runtime;
      throw new IllegalStateException("Claim transaction failed", failure);
    }
  }

  void dispatching(JobClaimDto claim) {
    pending.remove(claim.id());
  }

  void settle(String nodeId) {
    if (completion == null || pending.isEmpty()) return;
    var entries = pending.entrySet().iterator();
    while (entries.hasNext()) {
      var entry = entries.next();
      UUID id = entry.getKey();
      long seq = entry.getValue();
      ClaimSettlement result;
      try {
        result = completion.settleClaim(id, nodeId, seq);
      } catch (RuntimeException failure) {
        EngineScheduler.rethrowOutOfMemory(failure);
        entries.remove();
        pending.put(id, seq);
        failures.failed("Could not settle claim for job " + id, failure);
        return;
      }
      switch (result) {
        case RELEASED -> {
          entries.remove();
          log.infof("Gave back job %s because the reply to its claim commit was lost", id);
        }
        case NOT_HELD -> entries.remove();
        case BUSY -> {}
      }
    }
    failures.succeeded();
  }
}
