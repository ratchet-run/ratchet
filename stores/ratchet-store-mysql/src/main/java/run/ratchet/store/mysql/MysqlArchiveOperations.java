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
package run.ratchet.store.mysql;

import jakarta.persistence.Query;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.store.entity.ArchivedJobEntity;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.id.UuidV7Factory;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.mysql.converter.UuidByteArrayConverter;
import run.ratchet.store.spi.ArchiveStore;
import run.ratchet.store.sql.ExclusiveMicrosecondCutoff;
import run.ratchet.store.sql.SqlDialectCodec;
import run.ratchet.store.sql.SqlJobCrudOperations;
import run.ratchet.store.util.ArchiveExtensionData;
import run.ratchet.store.util.ArchiveHelper;
import run.ratchet.store.util.ArchiveParameterBinder;
import run.ratchet.store.util.ArchiveQuerySupport;
import run.ratchet.store.util.ArchiveRowMapper;
import run.ratchet.store.util.ExtensionArchiveJson;
import run.ratchet.store.util.RowValues;

final class MysqlArchiveOperations implements ArchiveStore {
  private static final int TERMINAL_READ_CHUNK_SIZE = 500;

  // language=MySQL
  private static final String INSERT_ARCHIVE_SQL =
      """
      INSERT INTO scheduler_job_archive (%s)
      VALUES %s
      """
          .formatted(
              ArchiveParameterBinder.ARCHIVE_COLUMNS,
              ArchiveParameterBinder.ARCHIVE_VALUE_PLACEHOLDERS);

  private final MysqlStoreContext ctx;
  private final MysqlBusinessKeyReservations reservations;
  private final MysqlJobRowMapper mapper;
  private final MysqlTagOperations tags;
  private final SqlJobCrudOperations jobs;

  MysqlArchiveOperations(
      MysqlStoreContext ctx,
      MysqlJobRowMapper mapper,
      MysqlTagOperations tags,
      SqlJobCrudOperations jobs) {
    this.ctx = ctx;
    this.reservations = new MysqlBusinessKeyReservations(ctx);
    this.mapper = mapper;
    this.tags = tags;
    this.jobs = jobs;
  }

  private static void prepareArchive(ArchivedJobEntity archive) {
    if (archive.getId() == null) {
      archive.setId(UuidV7Factory.create());
    }
    if (archive.getArchivedAt() == null) {
      archive.setArchivedAt(Instant.now());
    }
  }

  /**
   * Archives one terminal job in the caller's store transaction.
   *
   * @return the archived row that was inserted
   */
  @Override
  public ArchivedJobEntity archiveJob(JobEntity job, String reason, String archivedBy) {
    try {
      JobEntity hydrated = hydrateForArchive(job);
      ArchivedJobEntity archive = ArchiveHelper.buildArchive(hydrated, reason, archivedBy);
      prepareArchive(archive);
      ArchiveExtensionData extensionData = fetchArchiveExtensionData(List.of(hydrated.getId()));
      populateExtensionData(archive, extensionData, hydrated.getId());
      Query query = NativeQueries.create(ctx.em(), INSERT_ARCHIVE_SQL);
      ArchiveParameterBinder.bind(query, archive, 1, SqlDialectCodec.MYSQL::uuid);
      query.executeUpdate();
      return archive;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("archive job", e);
    }
  }

  /** Atomically archives and terminal-guard-deletes all supplied jobs. */
  @Override
  public int archiveAndDeleteJobsBatch(
      List<JobEntity> jobsToArchive, String reason, String archivedBy) {
    try {
      if (jobsToArchive.isEmpty()) {
        return 0;
      }

      List<UUID> ids = jobsToArchive.stream().map(JobEntity::getId).toList();
      List<UUID> ordered =
          ids.stream().distinct().sorted(Comparator.comparing(UUID::toString)).toList();
      List<JobEntity> currentJobs =
          ArchiveHelper.requireCurrentTerminalJobs(ids, lockTerminalJobs(ordered));
      ArchiveHelper.requireNoHeldJobs(reservations.heldOwners(ordered));
      tags.lockArchiveTags(ordered);
      ArchiveExtensionData extensionData =
          ArchiveExtensionData.fetchForUpdate(
              ctx.em(), ordered, SqlDialectCodec.MYSQL::uuid, RowValues::uuidOrNull);
      tags.hydrateArchivedTags(currentJobs);
      List<ArchivedJobEntity> archives = new ArrayList<>(jobsToArchive.size());
      for (JobEntity hydrated : currentJobs) {
        ArchivedJobEntity archive = ArchiveHelper.buildArchive(hydrated, reason, archivedBy);
        prepareArchive(archive);
        populateExtensionData(archive, extensionData, hydrated.getId());
        archives.add(archive);
      }

      String rows =
          String.join(
              ",",
              Collections.nCopies(
                  archives.size(), ArchiveParameterBinder.ARCHIVE_VALUE_PLACEHOLDERS));
      Query query =
          NativeQueries.create(
              ctx.em(),
              """
              INSERT INTO scheduler_job_archive (%s)
              VALUES %s
              """
                  .formatted(ArchiveParameterBinder.ARCHIVE_COLUMNS, rows));
      int parameter = 1;
      for (ArchivedJobEntity archive : archives) {
        parameter =
            ArchiveParameterBinder.bind(query, archive, parameter, SqlDialectCodec.MYSQL::uuid);
      }
      query.executeUpdate();
      return ArchiveHelper.requireAllDeleted(ids, jobs.deleteTerminalJobsByIds(ids));
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("archive and delete jobs batch", e);
    }
  }

  /** Takes current cold-row locks in the same order as terminal purge and failed-job retry. */
  private List<JobEntity> lockTerminalJobs(List<UUID> ids) {
    List<JobEntity> jobs = new ArrayList<>(ids.size());
    for (int start = 0; start < ids.size(); start += TERMINAL_READ_CHUNK_SIZE) {
      List<UUID> chunk = ids.subList(start, Math.min(start + TERMINAL_READ_CHUNK_SIZE, ids.size()));
      String placeholders = String.join(",", Collections.nCopies(chunk.size(), "?"));
      // The terminal row has no queue key. Locking its absence would contend with retry's insert.
      String sql =
          "SELECT "
              + MysqlJobRowMapper.TERMINAL_HYDRATION_SELECT
              + " FROM scheduler_job c FORCE INDEX (PRIMARY)"
              + " WHERE c.job_id IN ("
              + placeholders
              + ") AND c.terminal_status IS NOT NULL ORDER BY c.job_id FOR UPDATE";
      Query query = NativeQueries.create(ctx.em(), sql);
      int parameter = 1;
      for (UUID id : chunk) {
        query.setParameter(parameter++, UuidByteArrayConverter.toBytes(id));
      }
      @SuppressWarnings("unchecked")
      List<Object[]> rows = query.getResultList();
      for (Object[] row : rows) {
        jobs.add(mapper.hydrateJobEntity(row));
      }
    }
    return jobs;
  }

  @Override
  @SuppressWarnings("unchecked")
  public List<JobEntity> findJobsForArchiving(Instant olderThan, int limit) {
    try {
      var bound = new ExclusiveMicrosecondCutoff(olderThan);
      // language=MySQL
      String sql =
          """
          SELECT %s
          FROM scheduler_job c
          LEFT JOIN scheduler_job_queue q ON q.job_id = c.job_id
          WHERE c.terminal_status IS NOT NULL
            AND NOT EXISTS (SELECT 1 FROM scheduler_business_key_reservation r
              WHERE r.owner_job_id = c.job_id AND r.held_until IS NOT NULL)
            AND NOT EXISTS (SELECT 1 FROM scheduler_batch b WHERE b.batch_id = c.depends_on
              AND b.completion_processed = 0 AND b.reducer IS NOT NULL)
            AND NOT EXISTS (SELECT 1 FROM scheduler_batch pb
              JOIN scheduler_partition_set ps ON ps.set_id = pb.partition_set_id
              WHERE pb.partition_set_id IS NOT NULL AND ps.sealed_generation < pb.generation
                AND (c.job_id = pb.batch_id OR (c.job_type = 'BATCH_CHILD' AND c.depends_on = pb.batch_id))) AND c.terminated_at %s ?
          ORDER BY c.terminated_at ASC
          LIMIT ?
          """
              .formatted(MysqlJobRowMapper.HYDRATION_SELECT, bound.operator());
      List<Object[]> rows =
          NativeQueries.create(ctx.em(), sql)
              .setParameter(1, Timestamp.from(bound.floor()))
              .setParameter(2, limit)
              .getResultList();
      List<JobEntity> jobs = new ArrayList<>(rows.size());
      for (Object[] row : rows) {
        jobs.add(mapper.hydrateJobEntity(row));
      }
      tags.hydrateTagsBatch(jobs);
      return jobs;
    } catch (RatchetTransientStoreException e) {
      throw e;
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("find jobs for archiving", e);
    }
  }

  @Override
  public long countJobsForArchiving(Instant olderThan) {
    try {
      var bound = new ExclusiveMicrosecondCutoff(olderThan);
      // language=MySQL
      String sql =
          """
          SELECT COUNT(*) FROM scheduler_job c
          WHERE c.terminal_status IS NOT NULL
            AND NOT EXISTS (SELECT 1 FROM scheduler_business_key_reservation r
              WHERE r.owner_job_id = c.job_id AND r.held_until IS NOT NULL)
            AND c.terminated_at %s ?
            AND NOT EXISTS (SELECT 1 FROM scheduler_batch b WHERE b.batch_id = c.depends_on
              AND b.completion_processed = 0 AND b.reducer IS NOT NULL)
            AND NOT EXISTS (SELECT 1 FROM scheduler_batch pb
              JOIN scheduler_partition_set ps ON ps.set_id = pb.partition_set_id
              WHERE pb.partition_set_id IS NOT NULL AND ps.sealed_generation < pb.generation
                AND (c.job_id = pb.batch_id OR (c.job_type = 'BATCH_CHILD' AND c.depends_on = pb.batch_id)))
          """
              .formatted(bound.operator());
      Object result =
          NativeQueries.create(ctx.em(), sql)
              .setParameter(1, Timestamp.from(bound.floor()))
              .getSingleResult();
      return ((Number) result).longValue();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("count jobs for archiving", e);
    }
  }

  @Override
  @SuppressWarnings("SqlSourceToSinkFlow")
  public Optional<ArchivedJobEntity> findArchivedJob(UUID originalJobId) {
    Objects.requireNonNull(originalJobId, "originalJobId");
    try {
      String sql =
          """
          SELECT %s FROM scheduler_job_archive
          WHERE original_job_id = ? ORDER BY archived_at DESC
          LIMIT 1
          """
              .formatted(ArchiveParameterBinder.ARCHIVE_COLUMNS);
      Query query = NativeQueries.create(ctx.em(), sql);
      query.setParameter(1, UuidByteArrayConverter.toBytes(originalJobId));
      @SuppressWarnings("unchecked")
      List<Object[]> rows = query.getResultList();
      return rows.stream()
          .findFirst()
          .map(row -> ArchiveRowMapper.map(row, RowValues::instantOrNull));
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("find archived job", e);
    }
  }

  // SQL template is assembled from a compile-time-constant column list and AND-clauses defined in
  // this package; runtime values are bound as JDBC parameters via setParameter.
  @Override
  @SuppressWarnings("SqlSourceToSinkFlow")
  public List<ArchivedJobEntity> findArchivedJobs(
      String targetClass, String businessKey, Instant from, Instant to, int limit) {
    try {
      var searchQuery =
          ArchiveQuerySupport.buildFindArchivedJobsQuery(
              ArchiveParameterBinder.ARCHIVE_COLUMNS, targetClass, businessKey, from, to, limit);
      Query query = NativeQueries.create(ctx.em(), searchQuery.sql());
      ArchiveQuerySupport.bindParameters(query, searchQuery);
      @SuppressWarnings("unchecked")
      List<Object[]> rows = query.getResultList();
      return rows.stream().map(row -> ArchiveRowMapper.map(row, RowValues::instantOrNull)).toList();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("find archived jobs", e);
    }
  }

  @Override
  public int purgeArchivedJobs(Instant olderThan) {
    try {
      var bound = new ExclusiveMicrosecondCutoff(olderThan);
      // language=MySQL
      String sql = "DELETE FROM scheduler_job_archive WHERE archived_at " + bound.operator() + " ?";
      return NativeQueries.create(ctx.em(), sql)
          .setParameter(1, Timestamp.from(bound.floor()))
          .executeUpdate();
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("purge archived jobs", e);
    }
  }

  private JobEntity hydrateForArchive(JobEntity job) {
    return jobs.findById(job.getId())
        .orElseThrow(() -> new IllegalStateException("Job not found for archival: " + job.getId()));
  }

  private ArchiveExtensionData fetchArchiveExtensionData(List<UUID> jobIds) {
    return ArchiveExtensionData.fetch(
        ctx.em(), jobIds, true, true, SqlDialectCodec.MYSQL::uuid, RowValues::uuidOrNull);
  }

  private void populateExtensionData(
      ArchivedJobEntity archive, ArchiveExtensionData extensionData, UUID jobId) {
    archive.setProperties(ExtensionArchiveJson.propertiesJson(extensionData.properties(jobId)));
    archive.setExtensionState(ExtensionArchiveJson.extensionStateJson(extensionData.states(jobId)));
  }
}
