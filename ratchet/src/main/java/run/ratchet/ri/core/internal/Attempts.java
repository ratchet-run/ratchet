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

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.jboss.logging.Logger;
import run.ratchet.api.Nullable;

/** The claims tracked by the executor and watchdog on one node. */
final class Attempts {
  private static final Logger timeoutLog = Logger.getLogger(JobTimeoutHandler.class);
  private final long defaultTimeoutSeconds;
  private final Set<UUID> watchdogCancelledJobIds = ConcurrentHashMap.newKeySet();

  /** Attempts running on this node, by job id, so a user cancel can reach them. */
  private final ConcurrentHashMap<UUID, Set<Attempt>> localAttempts = new ConcurrentHashMap<>();

  Attempts(long defaultTimeoutSeconds) {
    this.defaultTimeoutSeconds = defaultTimeoutSeconds;
  }

  Attempt open(
      UUID jobId,
      int jobTimeoutSec,
      Instant executionStartTime,
      int baselineAttempts,
      long claimSeq,
      @Nullable String nodeId) {
    long timeoutSec = jobTimeoutSec > 0 ? jobTimeoutSec : defaultTimeoutSeconds;
    return new Attempt(
        jobId,
        executionStartTime.plusSeconds(timeoutSec),
        timeoutSec,
        executionStartTime,
        baselineAttempts,
        claimSeq,
        nodeId);
  }

  boolean requestUserCancel(UUID jobId) {
    Set<Attempt> attempts = localAttempts.get(jobId);
    if (attempts == null || attempts.isEmpty()) return false;
    attempts.forEach(Attempt::requestUserCancel);
    return true;
  }

  /** Returns local attempts that started before the cutoff and have no user cancel yet. */
  List<Attempt> localAttemptsStartedBefore(Instant cutoff) {
    List<Attempt> result = new ArrayList<>();
    for (Set<Attempt> attempts : localAttempts.values()) {
      for (Attempt attempt : attempts) {
        if (attempt.executionStartTime().isBefore(cutoff) && !attempt.isUserCancelRequested()) {
          result.add(attempt);
        }
      }
    }
    return result;
  }

  void track(Attempt attempt) {
    localAttempts.compute(
        attempt.jobId(),
        (id, attempts) -> {
          Set<Attempt> tracked = attempts != null ? attempts : ConcurrentHashMap.newKeySet();
          tracked.add(attempt);
          return tracked;
        });
  }

  void untrack(Attempt attempt) {
    localAttempts.computeIfPresent(
        attempt.jobId(),
        (id, attempts) -> {
          attempts.remove(attempt);
          return attempts.isEmpty() ? null : attempts;
        });
  }

  void finishWatchdogTimeout(Attempt attempt, Runnable transition, @Nullable AttemptWrites writes) {
    UUID jobId = attempt.jobId();
    String what = "hard-timeout transition for job " + jobId;
    Runnable finish =
        () -> {
          attempt.flushStateQuietly();
          try {
            if (writes != null) {
              writes.retryOutcome(what, transition);
            } else {
              transition.run();
            }
          } catch (Exception e) {
            timeoutLog.errorf(e, "Timeout post-processing error for job %s", jobId);
          } finally {
            clearWatchdogCancelled(jobId);
          }
        };
    if (writes == null) {
      finish.run();
    } else if (!writes.executeTimeout(what, finish)) {
      clearWatchdogCancelled(jobId);
      timeoutLog.infof(
          "This node is stopping; hard-timeout transition for job %s left to shutdown reset or"
              + " orphan recovery",
          jobId);
    }
  }

  void markWatchdogCancelled(UUID jobId) {
    watchdogCancelledJobIds.add(jobId);
  }

  void clearWatchdogCancelled(UUID jobId) {
    watchdogCancelledJobIds.remove(jobId);
  }

  boolean isWatchdogCancelled(UUID jobId) {
    return watchdogCancelledJobIds.contains(jobId);
  }
}
