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
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Function;
import run.ratchet.api.BusinessKeyHolder;
import run.ratchet.api.JobStatus;
import run.ratchet.api.JobType;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobMetadata;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.spi.ClaimState;
import run.ratchet.store.spi.JobCrudStore;
import run.ratchet.store.spi.StoredJob;
import run.ratchet.store.util.BusinessKeyReservations;
import run.ratchet.store.util.RowValues;
import run.ratchet.store.util.StatusClassifier;
import run.ratchet.store.util.StoredDataFailure;

/** Reads job rows with the installed dialect projection, mapper and tag loader. */
public final class SqlJobReadOperations implements SqlJobCrudOperations.Reads {

  private static final int FIND_BY_IDS_CHUNK_SIZE = 500;

  // language=SQL
  private static final String HYDRATION_FROM =
      """
      FROM scheduler_job c
      LEFT JOIN scheduler_job_queue q ON q.job_id = c.job_id
      """;

  private static final String SELECT_METADATA =
      "SELECT " + AbstractJobRowMapper.METADATA_SELECT + " " + HYDRATION_FROM;

  private final AbstractSqlStoreContext ctx;
  private final SqlDialectCodec codec;
  private final String selectJobs;
  private final String selectByKey;
  private final Function<Object[], JobEntity> mapRow;
  private final Consumer<JobEntity> loadTags;
  private final Consumer<List<JobEntity>> loadBatchTags;

  public SqlJobReadOperations(
      AbstractSqlStoreContext ctx,
      SqlDialectCodec codec,
      String projection,
      Function<Object[], JobEntity> mapRow,
      SqlTagOperations tags) {
    this.ctx = ctx;
    this.codec = codec;
    this.mapRow = mapRow;
    this.loadTags = tags::hydrateTagsSingle;
    this.loadBatchTags = tags::hydrateTagsBatch;
    String columnsAndFrom = projection + " " + HYDRATION_FROM;
    selectJobs = "SELECT " + columnsAndFrom;
    String whereKey = " WHERE c.idempotency_key = ?";
    selectByKey =
        switch (codec) {
          case MYSQL, POSTGRESQL -> selectJobs + whereKey + " LIMIT 1";
          case ORACLE -> selectJobs + whereKey + " FETCH FIRST 1 ROWS ONLY";
          case SQLSERVER -> "SELECT TOP 1 " + columnsAndFrom + whereKey;
        };
  }

  @Override
  public Optional<JobEntity> findById(UUID id) {
    try {
      return singleJob(selectJobs + " WHERE c.job_id = ?", codec.uuid(id));
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("find job by id", e);
    }
  }

  @Override
  @SuppressWarnings("unchecked")
  public Optional<JobMetadata> findMetadataById(UUID id) {
    try {
      String sql = SELECT_METADATA + " WHERE c.job_id = ?";
      List<Object[]> rows =
          NativeQueries.create(ctx.em(), sql).setParameter(1, codec.uuid(id)).getResultList();
      if (rows.isEmpty()) return Optional.empty();
      return Optional.of(JobMetadata.copyOf(mapRow.apply(rows.get(0))));
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("find job metadata by id", e);
    }
  }

  @Override
  public Optional<StoredJob> findStoredJob(UUID id) {
    return findStoredJob(id, false);
  }

  @Override
  public Optional<StoredJob> findStoredJobForCompletion(UUID id) {
    return findStoredJob(id, codec == SqlDialectCodec.MYSQL);
  }

  @SuppressWarnings("unchecked")
  private Optional<StoredJob> findStoredJob(UUID id, boolean sharedLock) {
    try {
      String sql = selectJobs + " WHERE c.job_id = ?" + (sharedLock ? " LOCK IN SHARE MODE" : "");
      List<Object[]> rows =
          NativeQueries.create(ctx.em(), sql).setParameter(1, codec.uuid(id)).getResultList();
      if (rows.isEmpty()) return Optional.empty();
      MappedRow row = readStoredJob(rows.get(0), mapRow);
      loadTags.accept(row.job());
      return Optional.of(row.storedJob());
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("find stored job", e);
    }
  }

  record MappedRow(JobEntity job, RuntimeException failure) {
    StoredJob storedJob() {
      if (failure == null) return new StoredJob.Decoded(job);
      return new StoredJob.Undecodable(
          JobMetadata.copyOf(job), job.getTags() == null ? List.of() : job.getTags(), failure);
    }
  }

  static MappedRow readStoredJob(Object[] row, Function<Object[], JobEntity> mapRow) {
    JobEntity job;
    try {
      job = mapRow.apply(row);
    } catch (RuntimeException failure) {
      StoredDataFailure kind = StoredDataFailure.classify(failure);
      if (kind != StoredDataFailure.UNREADABLE && kind != StoredDataFailure.NEWER_ENVELOPE)
        throw failure;
      try {
        job = mapRow.apply(AbstractJobRowMapper.metadataRow(row));
      } catch (RuntimeException metadataFailure) {
        if (metadataFailure != failure) metadataFailure.addSuppressed(failure);
        throw metadataFailure;
      }
      if (kind == StoredDataFailure.UNREADABLE) {
        var newer = AbstractJobRowMapper.newerEnvelope(row);
        if (newer != null) {
          newer.addSuppressed(failure);
          failure = newer;
        }
      }
      return new MappedRow(job, failure);
    }
    return new MappedRow(job, null);
  }

  @SuppressWarnings("unchecked")
  private Optional<JobEntity> singleJob(String sql, Object key) {
    List<Object[]> rows = NativeQueries.create(ctx.em(), sql).setParameter(1, key).getResultList();
    if (rows.isEmpty()) return Optional.empty();
    JobEntity job = mapRow.apply(rows.get(0));
    // Tags do not participate in completion planning; their query always uses the ordinary read.
    loadTags.accept(job);
    return Optional.of(job);
  }

  @Override
  public Optional<JobEntity> findByIdLatest(UUID id) {
    return findById(id);
  }

  @SuppressWarnings("unchecked")
  @Override
  public Optional<ClaimState> currentClaim(UUID jobId) {
    try {
      // language=SQL
      String sql =
          """
          SELECT status, claim_seq, attempts FROM scheduler_job_queue WHERE job_id = ?
          """;
      List<Object[]> rows =
          NativeQueries.create(ctx.em(), sql).setParameter(1, codec.uuid(jobId)).getResultList();
      if (rows.isEmpty()) {
        return Optional.empty();
      }
      Object[] row = rows.get(0);
      return Optional.of(
          new ClaimState(
              JobStatus.valueOf((String) row[0]),
              ((Number) row[1]).longValue(),
              ((Number) row[2]).intValue()));
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("read current claim", e);
    }
  }

  @Override
  public boolean wasCanceledUnderClaim(UUID id, long claimSeq) {
    if (claimSeq <= 0) return false;
    try {
      return !NativeQueries.create(
              ctx.em(),
              """
              SELECT canceled_claim_seq FROM scheduler_job
              WHERE job_id = ? AND terminal_status = 'CANCELED' AND canceled_claim_seq = ?
              """)
          .setParameter(1, codec.uuid(id))
          .setParameter(2, claimSeq)
          .getResultList()
          .isEmpty();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("read cancel claim", e);
    }
  }

  @SuppressWarnings("unchecked")
  @Override
  public JobStatus getJobStatus(UUID id) {
    try {
      // language=SQL
      String sql =
          """
          SELECT q.status, c.terminal_status
          FROM scheduler_job c
          LEFT JOIN scheduler_job_queue q ON q.job_id = c.job_id
          WHERE c.job_id = ?
          """;
      List<Object[]> results =
          NativeQueries.create(ctx.em(), sql).setParameter(1, codec.uuid(id)).getResultList();
      if (results.isEmpty()) {
        return null;
      }
      Object[] row = results.get(0);
      String live = (String) row[0];
      if (live != null) {
        return JobStatus.valueOf(live);
      }
      String terminal = (String) row[1];
      if (terminal != null) {
        return JobStatus.valueOf(terminal);
      }
      throw new IllegalStateException("Job " + id + " has no live or terminal status");
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("get job status", e);
    }
  }

  @SuppressWarnings("unchecked")
  @Override
  public Map<UUID, JobStatus> findStatusesByIds(Collection<UUID> ids) {
    List<UUID> uniqueIds = List.copyOf(new LinkedHashSet<>(ids));
    if (uniqueIds.size() > JobCrudStore.STATUS_READ_LIMIT) {
      throw new IllegalArgumentException("Too many job ids");
    }
    if (uniqueIds.isEmpty()) {
      return Map.of();
    }
    try {
      // language=SQL
      String sql =
          """
          SELECT c.job_id, q.status, c.terminal_status
          FROM scheduler_job c
          LEFT JOIN scheduler_job_queue q ON q.job_id = c.job_id
          WHERE c.job_id IN (%s)
          """
              .formatted(String.join(",", Collections.nCopies(uniqueIds.size(), "?")));
      Query query = NativeQueries.create(ctx.em(), sql);
      int parameter = 1;
      for (UUID id : uniqueIds) {
        query.setParameter(parameter++, codec.uuid(id));
      }
      List<Object[]> rows = query.getResultList();
      Map<UUID, JobStatus> result = new HashMap<>();
      for (Object[] row : rows) {
        String status = (String) (row[1] != null ? row[1] : row[2]);
        if (status != null) {
          result.put(RowValues.uuidOrNull(row[0]), JobStatus.valueOf(status));
        }
      }
      return result;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("find job statuses by ids", e);
    }
  }

  @Override
  public List<JobEntity> findByIds(List<UUID> ids) {
    return findByIds(ids, false, false);
  }

  @Override
  public List<JobMetadata> findMetadataByIds(List<UUID> ids) {
    return findMetadataByIds(ids, false);
  }

  @Override
  public List<JobMetadata> findMetadataByIdsForCompletion(List<UUID> ids) {
    return findMetadataByIds(ids, codec == SqlDialectCodec.MYSQL);
  }

  private List<JobMetadata> findMetadataByIds(List<UUID> ids, boolean sharedLock) {
    return findByIds(ids, true, sharedLock).stream().map(JobMetadata::copyOf).toList();
  }

  private List<JobEntity> findByIds(List<UUID> ids, boolean metadataOnly, boolean sharedLock) {
    try {
      if (ids.isEmpty()) {
        return List.of();
      }
      List<UUID> uniqueIds = ids.stream().distinct().toList();
      List<JobEntity> jobs = new ArrayList<>(uniqueIds.size());
      for (int start = 0; start < uniqueIds.size(); start += FIND_BY_IDS_CHUNK_SIZE) {
        jobs.addAll(
            findByIdsChunk(
                uniqueIds.subList(
                    start, Math.min(start + FIND_BY_IDS_CHUNK_SIZE, uniqueIds.size())),
                metadataOnly,
                sharedLock));
      }
      if (!metadataOnly) loadBatchTags.accept(jobs);
      return jobs;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException(
          metadataOnly ? "find job metadata by ids" : "find jobs by ids", e);
    }
  }

  @SuppressWarnings("unchecked")
  private List<JobEntity> findByIdsChunk(List<UUID> ids, boolean metadataOnly, boolean sharedLock) {
    String placeholders = String.join(",", Collections.nCopies(ids.size(), "?"));
    // language=SQL
    String sql =
        (metadataOnly ? SELECT_METADATA : selectJobs)
            + " WHERE c.job_id IN ("
            + placeholders
            + ")"
            + (sharedLock ? " LOCK IN SHARE MODE" : "");
    Query idsQuery = NativeQueries.create(ctx.em(), sql);
    int parameter = 1;
    for (UUID id : ids) {
      idsQuery.setParameter(parameter++, codec.uuid(id));
    }
    return hydrateRows(idsQuery.getResultList());
  }

  @SuppressWarnings("unchecked")
  @Override
  public Optional<BusinessKeyHolder> findBusinessKeyHolder(String businessKey) {
    try {
      // language=SQL
      String sql =
          """
          SELECT br.owner_job_id, br.owner_table, q.status, q.job_type, r.is_paused,
                 br.held_until, c.job_type
          FROM scheduler_business_key_reservation br
          LEFT JOIN scheduler_job_queue q
            ON br.owner_table = 'QUEUE' AND q.job_id = br.owner_job_id
          LEFT JOIN scheduler_recurring_job r
            ON br.owner_table = 'RECURRING' AND r.id = br.owner_job_id
          LEFT JOIN scheduler_job c
            ON br.held_until IS NOT NULL AND c.job_id = br.owner_job_id
          WHERE br.business_key = ?
          """;
      List<Object[]> rows =
          NativeQueries.create(ctx.em(), sql).setParameter(1, businessKey).getResultList();
      if (rows.isEmpty()) {
        return Optional.empty();
      }
      Object[] row = rows.get(0);
      UUID id = RowValues.uuidOrNull(row[0]);
      if (row[5] != null) {
        return row[6] == null
            ? Optional.empty()
            : Optional.of(
                new BusinessKeyHolder(
                    id,
                    JobExecutionType.valueOf((String) row[6]).toPublicType(),
                    JobStatus.CANCELED));
      }
      if (BusinessKeyReservations.OWNER_TABLE_QUEUE.equals(row[1]) && row[2] != null) {
        JobStatus status = JobStatus.valueOf((String) row[2]);
        if (!StatusClassifier.isLiveStatus(status)) {
          return Optional.empty();
        }
        return Optional.of(
            new BusinessKeyHolder(
                id, JobExecutionType.valueOf((String) row[3]).toPublicType(), status));
      }
      if (BusinessKeyReservations.OWNER_TABLE_RECURRING.equals(row[1]) && row[4] != null) {
        boolean paused =
            row[4] instanceof Boolean value ? value : ((Number) row[4]).intValue() != 0;
        return Optional.of(
            new BusinessKeyHolder(
                id, JobType.RECURRING, paused ? JobStatus.PAUSED : JobStatus.PENDING));
      }
      return Optional.empty();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("find business key holder", e);
    }
  }

  @SuppressWarnings("unchecked")
  @Override
  public Optional<UUID> findOriginalJobIdByIdempotencyKey(String idempotencyKey) {
    return SqlIdempotencyKeys.find(ctx, idempotencyKey);
  }

  @SuppressWarnings("unchecked")
  @Override
  public Optional<JobEntity> findByIdempotencyKey(String idempotencyKey) {
    try {
      return singleJob(selectByKey, idempotencyKey);
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException(
          usesLegacyReadLabels() ? "find by idempotency key" : "find job by idempotency key", e);
    }
  }

  @Override
  public List<JobEntity> findDependants(UUID parentJobId, int limit, int offset) {
    return findDependants(parentJobId, limit, offset, false, false);
  }

  @Override
  public List<JobMetadata> findDependantMetadata(UUID parentJobId, int limit, int offset) {
    return findDependantMetadata(parentJobId, limit, offset, false);
  }

  @Override
  public List<JobMetadata> findDependantMetadataForCompletion(
      UUID parentJobId, int limit, int offset) {
    return findDependantMetadata(parentJobId, limit, offset, codec == SqlDialectCodec.MYSQL);
  }

  private List<JobMetadata> findDependantMetadata(
      UUID parentJobId, int limit, int offset, boolean sharedLock) {
    return findDependants(parentJobId, limit, offset, true, sharedLock).stream()
        .map(JobMetadata::copyOf)
        .toList();
  }

  @SuppressWarnings("unchecked")
  private List<JobEntity> findDependants(
      UUID parentJobId, int limit, int offset, boolean metadataOnly, boolean sharedLock) {
    if (sharedLock && (limit < 0 || offset < 0)) {
      throw new IllegalArgumentException("limit and offset must be non-negative");
    }
    try {
      // language=SQL
      String sql =
          (metadataOnly ? SELECT_METADATA : selectJobs)
              + " WHERE c.depends_on = ? ORDER BY c.created_at ASC, c.job_id ASC"
              + (sharedLock ? " LIMIT ? OFFSET ? LOCK IN SHARE MODE" : "");
      Query query = NativeQueries.create(ctx.em(), sql).setParameter(1, codec.uuid(parentJobId));
      if (sharedLock) {
        // Keep LIMIT/OFFSET before the lock clause instead of relying on provider SQL rewriting.
        query.setParameter(2, limit).setParameter(3, offset);
      } else {
        query.setFirstResult(offset).setMaxResults(limit);
      }
      return metadataOnly
          ? hydrateRows(query.getResultList())
          : hydrateRowsWithTags(query.getResultList());
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException(
          metadataOnly
              ? "find dependant metadata"
              : usesLegacyReadLabels() ? "find dependants" : "find dependant jobs",
          e);
    }
  }

  private List<JobEntity> hydrateRows(List<Object[]> rows) {
    List<JobEntity> jobs = new ArrayList<>(rows.size());
    for (Object[] row : rows) jobs.add(mapRow.apply(row));
    return jobs;
  }

  public List<JobEntity> hydrateRowsWithTags(List<Object[]> rows) {
    List<JobEntity> jobs = hydrateRows(rows);
    loadBatchTags.accept(jobs);
    return jobs;
  }

  private boolean usesLegacyReadLabels() {
    return codec == SqlDialectCodec.MYSQL || codec == SqlDialectCodec.ORACLE;
  }
}
