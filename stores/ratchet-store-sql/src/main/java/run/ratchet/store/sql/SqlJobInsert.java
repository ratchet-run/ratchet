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

import jakarta.persistence.Query;
import java.sql.Timestamp;
import java.time.Instant;
import run.ratchet.api.exception.DuplicateIdempotencyKeyException;
import run.ratchet.store.BusinessKeyReservationConflictException;
import run.ratchet.store.context.AbstractSqlStoreContext;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.spi.TagStore;
import run.ratchet.store.util.BusinessKeyReservations;
import run.ratchet.store.util.StatusClassifier;

/** Orders single-row inserts and their key reservations within the caller's transaction. */
public abstract class SqlJobInsert implements SqlJobCrudOperations.Writes {

  protected enum TagErrors {
    TRANSLATE_WITH_CREATE,
    TRANSLATE_IN_TAG_STORE
  }

  protected final AbstractSqlStoreContext ctx;
  private final SqlBusinessKeyReservations reservations;
  private final TagStore tags;
  private final String coldInsertSql;
  private final String hotInsertSql;
  private final TagErrors tagErrors;

  protected SqlJobInsert(
      AbstractSqlStoreContext ctx,
      SqlBusinessKeyReservations reservations,
      TagStore tags,
      String coldInsertSql,
      String hotInsertSql,
      TagErrors tagErrors) {
    this.ctx = ctx;
    this.reservations = reservations;
    this.tags = tags;
    this.coldInsertSql = coldInsertSql;
    this.hotInsertSql = hotInsertSql;
    this.tagErrors = tagErrors;
  }

  protected abstract void bindColdInsert(Query query, JobEntity job, Timestamp now);

  protected abstract void bindHotInsert(Query query, JobEntity job, Timestamp now);

  protected abstract void executeColdTerminalBackfill(JobEntity job, Timestamp now);

  // Each dialect provides the statement and binds all job values.
  @SuppressWarnings("SqlSourceToSinkFlow")
  protected final void saveInsert(JobEntity job, boolean idempotencyKeyReserved, Instant now) {
    Timestamp nowTs = Timestamp.from(now);
    if (job.getCreatedAt() == null) {
      job.setCreatedAt(now);
    }
    if (job.getUpdatedAt() == null) {
      job.setUpdatedAt(now);
    }

    boolean recurring = job.getJobType() == JobExecutionType.RECURRING;
    boolean hasBkey = job.getBusinessKey() != null;
    boolean bornTerminal =
        job.getStatus() != null && StatusClassifier.isTerminalStatus(job.getStatus());

    try {
      Query coldInsert = NativeQueries.create(ctx.em(), coldInsertSql);
      bindColdInsert(coldInsert, job, nowTs);
      Query hotInsert = null;
      if (!bornTerminal && !recurring) {
        hotInsert = NativeQueries.create(ctx.em(), hotInsertSql);
        bindHotInsert(hotInsert, job, nowTs);
      }
      if (hasBkey && !bornTerminal) {
        String ownerTable =
            recurring
                ? BusinessKeyReservations.OWNER_TABLE_RECURRING
                : BusinessKeyReservations.OWNER_TABLE_QUEUE;
        if (!reservations.tryReserve(job.getBusinessKey(), job.getId(), ownerTable)) {
          throw new BusinessKeyReservationConflictException(job.getBusinessKey());
        }
      }
      // Ordinary creation: business-key reservation, idempotency key, cold row, hot row.
      // Partition creation has already reserved the ledger key before partition metadata.
      if (!idempotencyKeyReserved && !tryReserveIdempotencyKey(job, nowTs)) {
        if (hasBkey && !bornTerminal) {
          reservations.deleteReservationByOwner(job.getId());
        }
        throw new DuplicateIdempotencyKeyException(job.getIdempotencyKey());
      }
      coldInsert.executeUpdate();
      job.setRowVersion(0);
      if (bornTerminal) {
        executeColdTerminalBackfill(job, nowTs);
        job.setRowVersion(1);
        job.setTerminalStatus(job.getStatus());
      } else {
        if (!recurring) {
          hotInsert.executeUpdate();
          if (job.getVersion() == null) {
            job.setVersion(0);
          }
        }
      }
      if (tagErrors == TagErrors.TRANSLATE_WITH_CREATE) insertTags(job);
    } catch (RuntimeException e) {
      if (e instanceof BusinessKeyReservationConflictException
          || e instanceof DuplicateIdempotencyKeyException) {
        throw e;
      }
      if (ctx.constraintDetector().isDuplicateIdempotencyKey(e)) {
        throw new DuplicateIdempotencyKeyException(job.getIdempotencyKey(), e);
      }
      throw ctx.translateTransientStoreException("create job", e);
    }

    if (tagErrors == TagErrors.TRANSLATE_IN_TAG_STORE) insertTags(job);
  }

  private void insertTags(JobEntity job) {
    if (job.getTags() != null && !job.getTags().isEmpty()) {
      tags.insertTags(job.getId(), job.getTags());
    }
  }
}
