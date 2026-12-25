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

import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import run.ratchet.store.entity.ArchivedJobEntity;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.id.UuidV7Factory;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.spi.ArchiveStore;
import run.ratchet.store.sql.ArchiveParameterBinder;
import run.ratchet.store.sql.ExclusiveMicrosecondCutoff;
import run.ratchet.store.sql.SqlArchiveInsert;
import run.ratchet.store.sql.SqlArchiveReadOperations;
import run.ratchet.store.sql.SqlDialectCodec;
import run.ratchet.store.sql.SqlJobCrudOperations;
import run.ratchet.store.sql.SqlTerminalJobRows;
import run.ratchet.store.util.ArchiveExtensionData;
import run.ratchet.store.util.ArchiveHelper;
import run.ratchet.store.util.ExtensionArchiveJson;
import run.ratchet.store.util.RowValues;

final class MysqlArchiveOperations implements ArchiveStore {

  private static final String FIND_ARCHIVED_JOB_SQL =
      """
      SELECT %s FROM scheduler_job_archive
      WHERE original_job_id = ? ORDER BY archived_at DESC
      LIMIT 1
      """
          .formatted(ArchiveParameterBinder.ARCHIVE_COLUMNS);

  private final MysqlStoreContext ctx;
  private final SqlArchiveReadOperations archiveReads;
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
    this.archiveReads =
        new SqlArchiveReadOperations(ctx, SqlDialectCodec.MYSQL, FIND_ARCHIVED_JOB_SQL, "LIMIT ?");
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

  /** Atomically archives and terminal-guard-deletes all supplied jobs. */
  @Override
  public int archiveAndDeleteJobsBatch(List<UUID> ids, String reason, String archivedBy) {
    try {
      if (ids.isEmpty()) {
        return 0;
      }

      var rows = SqlTerminalJobRows.lockForArchive(ctx.em(), SqlDialectCodec.MYSQL, ids);
      List<UUID> ordered =
          ids.stream().distinct().sorted(Comparator.comparing(UUID::toString)).toList();
      List<JobEntity> currentJobs =
          ArchiveHelper.requireCurrentTerminalJobs(
              ids, rows.stream().map(mapper::hydrateJobEntity).toList());
      ArchiveHelper.requireNoHeldJobs(reservations.heldOwners(ordered));
      tags.lockArchiveTags(ordered);
      ArchiveExtensionData extensionData =
          ArchiveExtensionData.fetchForUpdate(
              ctx.em(), ordered, SqlDialectCodec.MYSQL::uuid, RowValues::uuidOrNull);
      tags.hydrateArchivedTags(currentJobs);
      List<ArchivedJobEntity> archives = new ArrayList<>(ids.size());
      for (JobEntity hydrated : currentJobs) {
        ArchivedJobEntity archive = ArchiveHelper.buildArchive(hydrated, reason, archivedBy);
        prepareArchive(archive);
        populateExtensionData(archive, extensionData, hydrated.getId());
        archives.add(archive);
      }

      SqlArchiveInsert.execute(
          ctx.em(),
          ArchiveParameterBinder.ARCHIVE_VALUE_PLACEHOLDERS,
          500,
          archives,
          SqlDialectCodec.MYSQL::uuid);
      return ArchiveHelper.requireAllDeleted(ids, jobs.deleteTerminalJobsByIds(ids));
    } catch (RuntimeException e) {
      throw ctx.translateTransientStoreException("archive and delete jobs batch", e);
    }
  }

  @Override
  public List<UUID> findJobIdsForArchiving(Instant olderThan, int limit) {
    try {
      var bound = new ExclusiveMicrosecondCutoff(olderThan);
      // language=MySQL
      String sql =
          """
          SELECT c.job_id
          FROM scheduler_job c
          WHERE %s
            AND NOT EXISTS (SELECT 1 FROM scheduler_business_key_reservation r
              WHERE r.owner_job_id = c.job_id AND r.owner_table = 'QUEUE' AND r.held_until IS NOT NULL)
            AND NOT EXISTS (SELECT 1 FROM scheduler_batch b WHERE b.batch_id = c.depends_on
              AND b.completion_processed = 0 AND b.reducer IS NOT NULL)
            AND NOT EXISTS (SELECT 1 FROM scheduler_batch pb
              JOIN scheduler_partition_set ps ON ps.set_id = pb.partition_set_id
              WHERE pb.partition_set_id IS NOT NULL AND ps.sealed_generation < pb.generation
                AND (c.job_id = pb.batch_id OR (c.job_type = 'BATCH_CHILD' AND c.depends_on = pb.batch_id))) AND c.terminated_at %s ?
          ORDER BY c.terminated_at ASC
          LIMIT ?
          """
              .formatted(SqlTerminalJobRows.ARCHIVE_CANDIDATE, bound.operator());
      List<?> rows =
          NativeQueries.create(ctx.em(), sql)
              .setParameter(1, Timestamp.from(bound.floor()))
              .setParameter(2, limit)
              .getResultList();
      return rows.stream().map(RowValues::uuidOrNull).toList();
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
          WHERE %s
            AND NOT EXISTS (SELECT 1 FROM scheduler_business_key_reservation r
              WHERE r.owner_job_id = c.job_id AND r.owner_table = 'QUEUE' AND r.held_until IS NOT NULL)
            AND c.terminated_at %s ?
            AND NOT EXISTS (SELECT 1 FROM scheduler_batch b WHERE b.batch_id = c.depends_on
              AND b.completion_processed = 0 AND b.reducer IS NOT NULL)
            AND NOT EXISTS (SELECT 1 FROM scheduler_batch pb
              JOIN scheduler_partition_set ps ON ps.set_id = pb.partition_set_id
              WHERE pb.partition_set_id IS NOT NULL AND ps.sealed_generation < pb.generation
                AND (c.job_id = pb.batch_id OR (c.job_type = 'BATCH_CHILD' AND c.depends_on = pb.batch_id)))
          """
              .formatted(SqlTerminalJobRows.ARCHIVE_CANDIDATE, bound.operator());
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
  public Optional<ArchivedJobEntity> findArchivedJob(UUID originalJobId) {
    return archiveReads.findArchivedJob(originalJobId);
  }

  @Override
  public List<ArchivedJobEntity> findArchivedJobs(
      String targetClass, String businessKey, Instant from, Instant to, int limit) {
    return archiveReads.findArchivedJobs(targetClass, businessKey, from, to, limit);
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

  private void populateExtensionData(
      ArchivedJobEntity archive, ArchiveExtensionData extensionData, UUID jobId) {
    archive.setProperties(ExtensionArchiveJson.propertiesJson(extensionData.properties(jobId)));
    archive.setExtensionState(ExtensionArchiveJson.extensionStateJson(extensionData.states(jobId)));
  }
}
