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
package run.ratchet.store.sql;

import java.util.List;
import java.util.UUID;
import java.util.function.Supplier;
import org.jboss.logging.Logger;
import run.ratchet.api.JobStatus;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.util.StatusClassifier;

/** Executes the four queue transitions with the installed dialect's clock and row locks. */
public abstract class SqlJobStatusTransitions
    implements SqlJobLifecycleOperations.StatusTransitions {
  private final AbstractSqlStoreContext ctx;
  private final SqlDialectCodec codec;
  private final Logger log;
  private final String pickupSql;
  private final String pauseSql;
  private final String resumeSql;
  private final String lockPausedSql;
  private final boolean translateGuards;

  protected SqlJobStatusTransitions(
      AbstractSqlStoreContext ctx,
      SqlDialectCodec codec,
      String pickupSql,
      String pauseSql,
      String resumeSql,
      String lockPausedSql) {
    this.ctx = ctx;
    this.codec = codec;
    this.log = Logger.getLogger(getClass());
    this.pickupSql = pickupSql;
    this.pauseSql = pauseSql;
    this.resumeSql = resumeSql;
    this.lockPausedSql = lockPausedSql;
    translateGuards = codec == SqlDialectCodec.MYSQL || codec == SqlDialectCodec.ORACLE;
  }

  @Override
  public boolean tryPickUpJob(UUID id, String nodeId) {
    Supplier<Integer> update =
        () ->
            NativeQueries.create(ctx.em(), pickupSql)
                .setParameter(1, nodeId)
                .setParameter(2, codec.uuid(id))
                .executeUpdate();
    return ctx.timedStoreOperation(
            "pickup_job",
            translateGuards ? () -> translated("pickup job", update) : update,
            updated -> updated > 0 ? "updated" : "miss")
        > 0;
  }

  @Override
  public boolean transitionToPaused(UUID id, JobStatus expected) {
    if (translateGuards) {
      return translated(
          "transition to paused", () -> canPause(id, expected) && pause(id, expected));
    }
    return canPause(id, expected)
        && translated("transition job to paused", () -> pause(id, expected));
  }

  private boolean canPause(UUID id, JobStatus expected) {
    if (expected == JobStatus.PAUSED) {
      throw new IllegalArgumentException("transitionToPaused expects expected != PAUSED");
    }
    if (expected == JobStatus.WAITING) {
      log.debugf("transitionToPaused(%s, WAITING) is a no-op — waiting jobs cannot be paused", id);
      return false;
    }
    if (!StatusClassifier.isLiveStatus(expected)) {
      log.debugf(
          "transitionToPaused(%s, %s) is a no-op post hot/cold-split — terminal jobs cannot be"
              + " paused",
          id, expected);
      return false;
    }
    return true;
  }

  private boolean pause(UUID id, JobStatus expected) {
    return NativeQueries.create(ctx.em(), pauseSql)
            .setParameter(1, expected.name())
            .setParameter(2, codec.uuid(id))
            .setParameter(3, expected.name())
            .executeUpdate()
        > 0;
  }

  @Override
  public boolean transitionFromPaused(UUID id, JobStatus target) {
    if (translateGuards) {
      return translated(
          "transition from paused",
          () -> {
            checkResumeTarget(target);
            return resume(id, target);
          });
    }
    checkResumeTarget(target);
    return translated("transition job from paused", () -> resume(id, target));
  }

  private static void checkResumeTarget(JobStatus target) {
    if (!StatusClassifier.isLiveStatus(target)
        || target == JobStatus.PAUSED
        || target == JobStatus.WAITING) {
      throw new IllegalArgumentException(
          "transitionFromPaused expects a non-PAUSED live status; got " + target);
    }
  }

  private boolean resume(UUID id, JobStatus target) {
    return NativeQueries.create(ctx.em(), resumeSql)
            .setParameter(1, target.name())
            .setParameter(2, codec.uuid(id))
            .executeUpdate()
        > 0;
  }

  @Override
  public JobStatus transitionFromPausedAtomic(UUID id) {
    String operation =
        translateGuards
            ? "transition from paused atomically"
            : "transition job from paused atomically";
    return translated(
        operation,
        () -> {
          // SqlJobStoreImpl owns the transaction spanning this locking read and the resume update.
          List<?> results =
              NativeQueries.create(ctx.em(), lockPausedSql)
                  .setParameter(1, codec.uuid(id))
                  .getResultList();
          if (results.isEmpty()) return null;
          String pausedFrom = (String) results.get(0);
          JobStatus target =
              pausedFrom != null ? pausedFromStatus(id, pausedFrom) : JobStatus.PENDING;
          return resume(id, target) ? target : null;
        });
  }

  /** Decodes a locked paused-from status. An unknown one refuses the resume before any write. */
  private static JobStatus pausedFromStatus(UUID id, String pausedFrom) {
    try {
      return JobStatus.valueOf(pausedFrom);
    } catch (IllegalArgumentException e) {
      throw new IllegalStateException(
          "Job "
              + id
              + " was paused from status "
              + pausedFrom
              + ", which this version of Ratchet does not know, so it stays PAUSED. Resume it on a"
              + " node that runs the version that paused it.",
          e);
    }
  }

  private <T> T translated(String operation, Supplier<T> call) {
    try {
      return call.get();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException(operation, e);
    }
  }
}
