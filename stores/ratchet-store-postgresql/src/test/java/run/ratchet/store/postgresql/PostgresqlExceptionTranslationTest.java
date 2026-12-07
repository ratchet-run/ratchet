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
package run.ratchet.store.postgresql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import jakarta.persistence.EntityManager;
import jakarta.persistence.PersistenceException;
import jakarta.persistence.Query;
import java.lang.reflect.Proxy;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobStatus;
import run.ratchet.api.exception.RatchetOptimisticLockException;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.spi.JobStateStore.StateWriteResult;
import run.ratchet.store.sql.SqlExtensionOperations;

class PostgresqlExceptionTranslationTest {

  private static final UUID JOB_ID = UUID.fromString("019ae3d1-3f82-7e18-9f09-a9f000000031");

  @Test
  void stateOperationsTranslateTransientFailures() {
    RuntimeException failure = new RuntimeException(new SQLTransientConnectionException("lost"));
    var states = stateOperations(failure, false);
    assertThrows(
        RatchetTransientStoreException.class, () -> states.getState(UUID.randomUUID(), "test"));
    assertThrows(
        RatchetTransientStoreException.class,
        () -> states.updateState(UUID.randomUUID(), "test", "{}", 0, 7L));
  }

  @Test
  void stateOperationsPreservePermanentFailure() {
    RuntimeException failure = new RuntimeException(new SQLException("syntax error", "42000"));
    var states = stateOperations(failure, false);
    assertSame(
        failure,
        assertThrows(RuntimeException.class, () -> states.getState(UUID.randomUUID(), "test")));
    assertSame(
        failure,
        assertThrows(
            RuntimeException.class,
            () -> states.updateState(UUID.randomUUID(), "test", "{}", 0, 7L)));
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(ints = 3)
  void claimStateTranslatesTransientWriteFailures(Integer expectedVersion) {
    RuntimeException failure = new RuntimeException(new SQLTransientConnectionException("lost"));
    var states = stateOperations(failure, false);
    var thrown =
        assertThrows(
            RatchetTransientStoreException.class,
            () -> states.writeClaimState(UUID.randomUUID(), "test", "{}", expectedVersion));
    assertSame(failure, thrown.getCause());
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(ints = 3)
  void claimStatePreservesPermanentWriteFailures(Integer expectedVersion) {
    RuntimeException failure = new RuntimeException(new SQLException("syntax error", "42000"));
    var states = stateOperations(failure, false);
    assertSame(
        failure,
        assertThrows(
            RuntimeException.class,
            () -> states.writeClaimState(UUID.randomUUID(), "test", "{}", expectedVersion)));
  }

  @Test
  void plainStateInitPreservesDuplicateMessageAndCause() {
    RuntimeException duplicate = new RuntimeException(new SQLException("duplicate", "23505", 0));
    var thrown =
        assertThrows(
            IllegalStateException.class,
            () -> stateOperations(duplicate, true).initState(UUID.randomUUID(), "test", "{}"));
    assertTrue(thrown.getMessage().startsWith("extension state already initialized"));
    assertSame(duplicate, thrown.getCause());
  }

  @Test
  void fencedStateInitPreservesDuplicateDetection() {
    RuntimeException duplicate = new RuntimeException(new SQLException("duplicate", "23505", 0));
    assertEquals(
        StateWriteResult.VERSION_CONFLICT,
        stateOperations(duplicate, true).initState(UUID.randomUUID(), "test", "{}", 7L));
    assertEquals(
        StateWriteResult.VERSION_CONFLICT,
        stateOperations(duplicate, true).writeClaimState(UUID.randomUUID(), "test", "{}", null));
  }

  private SqlExtensionOperations stateOperations(RuntimeException failure, boolean duplicate) {
    EntityManager em =
        (EntityManager)
            Proxy.newProxyInstance(
                EntityManager.class.getClassLoader(),
                new Class<?>[] {EntityManager.class},
                (proxy, method, args) -> {
                  if (!"createNativeQuery".equals(method.getName()))
                    throw new AssertionError(method.getName());
                  String sql = (String) args[0];
                  return Proxy.newProxyInstance(
                      Query.class.getClassLoader(),
                      new Class<?>[] {Query.class},
                      (query, operation, parameters) -> {
                        switch (operation.getName()) {
                          case "setHint":
                          case "setParameter":
                            return query;
                          case "getResultList":
                            if (!duplicate && sql.contains("SELECT state, version")) throw failure;
                            if (sql.contains("SELECT claim_seq, status"))
                              return List.<Object[]>of(new Object[] {7L, "RUNNING"});
                            return List.of(0);
                          case "executeUpdate":
                            throw failure;
                          default:
                            throw new AssertionError(operation.getName());
                        }
                      });
                });
    return new SqlExtensionOperations(
        new PostgresqlExtensionOperations(new PostgresqlStoreContext(em)));
  }

  @Test
  void scheduledTimeSaveRejectsConcurrentModificationBeforeColdUpdate() {
    assertScheduledTimeSave(0);
  }

  @Test
  void scheduledTimeSaveAlsoUpdatesColdRow() {
    assertScheduledTimeSave(1);
  }

  @Test
  void scheduledTimeSaveKeepsVersionsWhenColdUpdateFails() {
    assertScheduledTimeSave(1, 0);
  }

  private static void assertScheduledTimeSave(int hotUpdateCount) {
    assertScheduledTimeSave(hotUpdateCount, 1);
  }

  private static void assertScheduledTimeSave(int hotUpdateCount, int coldUpdateCount) {
    Instant storedTime = Instant.parse("2026-11-14T00:00:00Z");
    JobEntity job = new JobEntity();
    job.setId(JOB_ID);
    job.setStatus(JobStatus.PENDING);
    job.setVersion(7);
    job.setRowVersion(3);
    job.setScheduledTime(storedTime.plusSeconds(60));
    job.setResourceName("changed-resource");
    Object[] snapshot = {"PENDING", storedTime, 0, null, null, null, null, 7, null, 3};
    AtomicInteger statements = new AtomicInteger();
    AtomicInteger coldUpdates = new AtomicInteger();
    AtomicInteger versionBindings = new AtomicInteger();
    EntityManager em =
        (EntityManager)
            Proxy.newProxyInstance(
                EntityManager.class.getClassLoader(),
                new Class<?>[] {EntityManager.class},
                (proxy, method, args) -> {
                  if (!"createNativeQuery".equals(method.getName())) {
                    throw new UnsupportedOperationException(method.getName());
                  }
                  String sql = (String) args[0];
                  boolean waiterCleanup = sql.contains("DELETE FROM scheduler_resource_waiter");
                  int statement = waiterCleanup ? -1 : statements.getAndIncrement();
                  if (waiterCleanup) {
                    assertTrue(sql.contains("WHERE job_id = ?"));
                  } else if (statement == 0) {
                    assertTrue(sql.contains("SELECT job_id FROM scheduler_job_queue"));
                  } else if (statement == 2) {
                    assertTrue(sql.contains("WHERE job_id = ? AND status = ? AND version = ?"));
                  } else if (statement == 3) {
                    assertTrue(sql.contains("UPDATE scheduler_job"));
                    assertTrue(sql.contains("SET params = "));
                  } else {
                    assertEquals(1, statement);
                  }
                  return Proxy.newProxyInstance(
                      Query.class.getClassLoader(),
                      new Class<?>[] {Query.class},
                      (query, queryMethod, parameters) -> {
                        switch (queryMethod.getName()) {
                          case "setHint":
                            return query;
                          case "setParameter":
                            if (statement == 2 && Integer.valueOf(4).equals(parameters[0])) {
                              assertEquals(7, parameters[1]);
                              versionBindings.incrementAndGet();
                            }
                            return query;
                          case "getResultList":
                            if (statement == 0) {
                              return List.of(JOB_ID);
                            }
                            assertEquals(1, statement);
                            return Collections.singletonList(snapshot);
                          case "executeUpdate":
                            if (waiterCleanup) {
                              return 1;
                            }
                            if (statement == 2) {
                              return hotUpdateCount;
                            }
                            assertEquals(3, statement);
                            coldUpdates.incrementAndGet();
                            return coldUpdateCount;
                          default:
                            throw new UnsupportedOperationException(queryMethod.getName());
                        }
                      });
                });
    var ctx = new PostgresqlStoreContext(em);
    var writes =
        new PostgresqlJobWriteOperations(
            ctx, new PostgresqlBusinessKeyReservations(ctx), new PostgresqlTagOperations(ctx));
    if (hotUpdateCount == 0) {
      var failure = assertThrows(RatchetOptimisticLockException.class, () -> writes.save(job));
      assertEquals("Concurrent modification on job " + JOB_ID, failure.getMessage());
      assertEquals(3, statements.get());
      assertEquals(0, coldUpdates.get());
    } else if (coldUpdateCount == 0) {
      var failure = assertThrows(RatchetOptimisticLockException.class, () -> writes.save(job));
      assertEquals("Concurrent modification on job " + JOB_ID, failure.getMessage());
      assertEquals(4, statements.get());
      assertEquals(1, coldUpdates.get());
      assertEquals(3, job.getRowVersion());
    } else {
      writes.save(job);
      assertEquals(4, statements.get());
      assertEquals(1, coldUpdates.get());
      assertEquals(4, job.getRowVersion());
    }
    assertEquals(1, versionBindings.get());
    assertEquals(hotUpdateCount == 0 || coldUpdateCount == 0 ? 7 : 8, job.getVersion());
  }

  @Test
  void saveTranslatesSnapshotDeadlock() {
    var writes =
        writeOperations(entityManager(queryReturning(List.of(JOB_ID)), queryThrowingOnResults()));

    assertThrows(RatchetTransientStoreException.class, () -> writes.save(existingJob()));
  }

  @Test
  void saveTranslatesColdUpdateDeadlock() {
    Object[] snapshot = {"PENDING", null, 0, null, null, null, null, 0, null, 0};
    var writes =
        writeOperations(
            entityManager(
                queryReturning(List.of(JOB_ID)),
                queryReturning(Collections.singletonList(snapshot)),
                queryThrowingOnExecute()));

    assertThrows(RatchetTransientStoreException.class, () -> writes.save(existingJob()));
  }

  @Test
  void saveInsertTranslatesFirstWriteDeadlock() {
    // Cold and hot INSERTs are prepared before the idempotency reservation writes first.
    var writes =
        writeOperations(
            entityManager(
                queryReturningUpdate(1), queryReturningUpdate(1), queryThrowingOnExecute()));

    assertThrows(RatchetTransientStoreException.class, () -> writes.saveInsert(existingJob()));
  }

  @Test
  void bulkInsertTranslatesFirstWriteDeadlock() {
    var writes = writeOperations(entityManager(queryThrowingOnExecute()));

    assertThrows(
        RatchetTransientStoreException.class, () -> writes.bulkInsert(List.of(existingJob())));
  }

  @Test
  void saveMissingJobLeavesIllegalStateExceptionUnchanged() {
    var writes =
        writeOperations(entityManager(queryReturning(List.of()), queryReturning(List.of())));

    assertThrows(IllegalStateException.class, () -> writes.save(existingJob()));
  }

  private static JobEntity existingJob() {
    JobEntity job = new JobEntity();
    job.setId(JOB_ID);
    job.setJobType(JobExecutionType.SINGLE);
    job.setVersion(0);
    job.setRowVersion(0);
    return job;
  }

  private static PostgresqlJobWriteOperations writeOperations(EntityManager em) {
    var ctx = new PostgresqlStoreContext(em);
    return new PostgresqlJobWriteOperations(
        ctx, new PostgresqlBusinessKeyReservations(ctx), new PostgresqlTagOperations(ctx));
  }

  @Test
  void archiveJobTranslatesInsertDeadlock() {
    EntityManager em =
        entityManager(
            queryReturning(Collections.singletonList(terminalRow())),
            queryReturning(List.of()),
            // archive copy of extension data: properties + extension-state reads
            queryReturning(List.of()),
            queryReturning(List.of()),
            queryThrowingOnExecute());
    var ctx = new PostgresqlStoreContext(em);
    var tags = new PostgresqlTagOperations(ctx);
    var reads = PostgresqlSqlDialectProvider.reads(ctx, tags);
    var deletes =
        new PostgresqlJobDeleteOperations(ctx, new PostgresqlBusinessKeyReservations(ctx));
    var archives = new PostgresqlArchiveOperations(ctx, reads, deletes);
    JobEntity input = new JobEntity();
    input.setId(JOB_ID);

    assertThrows(
        RatchetTransientStoreException.class,
        () -> archives.archiveJob(input, "retention", "test"));
  }

  @Test
  void findJobsForArchivingTranslatesDeadlock() {
    var archives = archiveOperations(entityManager(queryThrowingOnResults()));

    assertThrows(
        RatchetTransientStoreException.class,
        () -> archives.findJobsForArchiving(Instant.now(), 10));
  }

  @Test
  void findJobsForArchivingDoesNotRewrapInnerTagFailure() {
    var archives =
        archiveOperations(
            entityManager(
                queryReturning(Collections.singletonList(terminalRow())),
                queryThrowingOnResults()));

    RatchetTransientStoreException thrown =
        assertThrows(
            RatchetTransientStoreException.class,
            () -> archives.findJobsForArchiving(Instant.now(), 10));
    // The guard rethrows the inner transient as-is; it is not re-translated to the outer op label.
    assertTrue(thrown.getMessage().contains("hydrate job tags batch"));
  }

  @Test
  void findArchivedJobsTranslatesDeadlock() {
    var archives = archiveOperations(entityManager(queryThrowingOnResults()));

    assertThrows(
        RatchetTransientStoreException.class,
        () -> archives.findArchivedJobs("Job", null, null, null, 10));
  }

  @Test
  void purgeArchivedJobsTranslatesDeadlock() {
    var archives = archiveOperations(entityManager(queryThrowingOnExecute()));

    assertThrows(
        RatchetTransientStoreException.class, () -> archives.purgeArchivedJobs(Instant.now()));
  }

  private static PostgresqlArchiveOperations archiveOperations(EntityManager em) {
    var ctx = new PostgresqlStoreContext(em);
    var tags = new PostgresqlTagOperations(ctx);
    var reads = PostgresqlSqlDialectProvider.reads(ctx, tags);
    var deletes =
        new PostgresqlJobDeleteOperations(ctx, new PostgresqlBusinessKeyReservations(ctx));
    return new PostgresqlArchiveOperations(ctx, reads, deletes);
  }

  @Test
  void businessKeyReservationsTranslateDeadlock() {
    var reservations =
        new PostgresqlBusinessKeyReservations(
            new PostgresqlStoreContext(entityManager(queryThrowingOnExecute())));

    assertThrows(
        RatchetTransientStoreException.class,
        () ->
            reservations.insertReservation(
                "key", JOB_ID, PostgresqlBusinessKeyReservations.OWNER_TABLE_QUEUE));
  }

  @Test
  void deleteOperationsTranslateDeadlock() {
    var deletes =
        new PostgresqlJobDeleteOperations(
            new PostgresqlStoreContext(
                entityManager(
                    queryReturning(List.of(JOB_ID)),
                    queryReturning(List.of(JOB_ID)),
                    queryReturning(List.of(JOB_ID)),
                    queryThrowingOnExecute())),
            new PostgresqlBusinessKeyReservations(
                new PostgresqlStoreContext(entityManager(queryReturningUpdate(1)))));

    assertThrows(
        RatchetTransientStoreException.class,
        () -> deletes.resetOrphanJobsForNode("node", 3, 500).reset());
  }

  @Test
  void readOperationsTranslateDeadlock() {
    var ctx = new PostgresqlStoreContext(entityManager(queryThrowingOnResults()));
    var reads = PostgresqlSqlDialectProvider.reads(ctx, new PostgresqlTagOperations(ctx));

    assertThrows(RatchetTransientStoreException.class, () -> reads.findById(JOB_ID));
  }

  @Test
  void queryOperationsTranslateSearchDeadlock() {
    var ctx = new PostgresqlStoreContext(entityManager(queryThrowingOnResults()));
    var queries = new PostgresqlJobQueryOperations(ctx, new PostgresqlTagOperations(ctx));

    assertThrows(RatchetTransientStoreException.class, () -> queries.searchJobs(null, 10, 0));
  }

  @Test
  void queryOperationsTranslateCountDeadlock() {
    var ctx = new PostgresqlStoreContext(entityManager(queryThrowingOnSingleResult()));
    var queries = new PostgresqlJobQueryOperations(ctx, new PostgresqlTagOperations(ctx));

    assertThrows(RatchetTransientStoreException.class, () -> queries.countJobs(null));
  }

  @Test
  void statusTransitionsTranslateDeadlock() {
    var transitions =
        new PostgresqlJobStatusTransitions(
            new PostgresqlStoreContext(entityManager(queryThrowingOnExecute())));

    assertThrows(
        RatchetTransientStoreException.class, () -> transitions.tryPickUpJob(JOB_ID, "node"));
  }

  @Test
  void terminalOperationsTranslateDeadlock() {
    var ctx =
        new PostgresqlStoreContext(
            entityManager(queryReturning(List.of()), queryThrowingOnExecute()));
    var terminals =
        new PostgresqlJobTerminalOperations(
            ctx, new PostgresqlBusinessKeyReservations(ctx), new PostgresqlBatchOperations(ctx));

    assertThrows(
        RatchetTransientStoreException.class,
        () -> terminals.scheduleJobRetry(JOB_ID, "boom", Instant.now(), 1, null));
  }

  @Test
  void releaseClaimTranslatesDeadlock() {
    var ctx =
        new PostgresqlStoreContext(
            entityManager(queryReturning(List.of()), queryThrowingOnExecute()));
    var terminals =
        new PostgresqlJobTerminalOperations(
            ctx, new PostgresqlBusinessKeyReservations(ctx), new PostgresqlBatchOperations(ctx));

    assertThrows(
        RatchetTransientStoreException.class,
        () -> terminals.releaseClaim(JOB_ID, "boom", Instant.now(), 1, 7L));
  }

  @Test
  void tagOperationsTranslateDeadlock() {
    var tags =
        new PostgresqlTagOperations(
            new PostgresqlStoreContext(entityManager(queryThrowingOnExecute())));

    assertThrows(RatchetTransientStoreException.class, () -> tags.deleteTagsByJobId(JOB_ID));
  }

  @Test
  void nodeLockOperationsTranslateDeadlock() {
    var locks =
        PostgresqlNodeLockOperations.create(
            new PostgresqlStoreContext(entityManager(queryThrowingOnExecute())));

    assertThrows(
        RatchetTransientStoreException.class,
        () -> locks.tryLock("scheduler", Duration.ofSeconds(30), "node-1"));
  }

  @Test
  void signalOperationsTranslateDeadlock() {
    var signals =
        PostgresqlSignalOperations.create(
            new PostgresqlStoreContext(entityManager(queryThrowingOnExecute())));

    assertThrows(
        RatchetTransientStoreException.class,
        () ->
            signals.deliverSignalByKey(
                "approval", "{}", "json", "APPROVED", null, "node-1", Instant.EPOCH, "delivery-1"));
  }

  @Test
  void resourcePermitReleaseTranslatesDeadlock() {
    var auxiliary =
        new PostgresqlAuxiliaryOperations(
            new PostgresqlStoreContext(entityManager(queryThrowingOnExecute())));

    assertThrows(
        RatchetTransientStoreException.class, () -> auxiliary.releasePermit("api", JOB_ID, 0L));
  }

  private static EntityManager entityManager(Query... queries) {
    AtomicInteger nextQuery = new AtomicInteger();
    return (EntityManager)
        Proxy.newProxyInstance(
            EntityManager.class.getClassLoader(),
            new Class<?>[] {EntityManager.class},
            (proxy, method, args) -> {
              if ("createNativeQuery".equals(method.getName())) {
                return queries[nextQuery.getAndIncrement()];
              }
              if ("contains".equals(method.getName())
                  || "isJoinedToTransaction".equals(method.getName())) {
                return false;
              }
              throw new UnsupportedOperationException(method.getName());
            });
  }

  private static Query queryReturning(List<?> rows) {
    return query(rows, 1, null, null);
  }

  private static Query queryReturningUpdate(int updated) {
    return query(List.of(), updated, null, null);
  }

  private static Query queryThrowingOnExecute() {
    return query(List.of(), 0, deadlock(), null);
  }

  private static Query queryThrowingOnResults() {
    return query(List.of(), 0, null, deadlock());
  }

  private static Query queryThrowingOnSingleResult() {
    return query(List.of(), 0, null, null, deadlock());
  }

  private static Query query(
      List<?> rows, int updated, RuntimeException executeFailure, RuntimeException resultsFailure) {
    return query(rows, updated, executeFailure, resultsFailure, null);
  }

  private static Query query(
      List<?> rows,
      int updated,
      RuntimeException executeFailure,
      RuntimeException resultsFailure,
      RuntimeException singleResultFailure) {
    return (Query)
        Proxy.newProxyInstance(
            Query.class.getClassLoader(),
            new Class<?>[] {Query.class},
            (proxy, method, args) -> {
              return switch (method.getName()) {
                case "setHint", "setParameter", "setFirstResult", "setMaxResults" -> proxy;
                case "executeUpdate" -> {
                  if (executeFailure != null) {
                    throw executeFailure;
                  }
                  yield updated;
                }
                case "getResultList" -> {
                  if (resultsFailure != null) {
                    throw resultsFailure;
                  }
                  yield rows;
                }
                case "getSingleResult" -> {
                  if (singleResultFailure != null) {
                    throw singleResultFailure;
                  }
                  yield rows.isEmpty() ? 0 : rows.get(0);
                }
                default -> throw new UnsupportedOperationException(method.getName());
              };
            });
  }

  private static RuntimeException deadlock() {
    return new PersistenceException("deadlock", new SQLException("deadlock", "40P01"));
  }

  private static Object[] terminalRow() {
    Object[] row = new Object[PostgresqlJobRowMapper.HYDRATION_COL_COUNT];
    row[53] = 0L;
    Instant now = Instant.parse("2026-05-12T14:30:00Z");
    row[0] = JOB_ID;
    row[1] = JobExecutionType.SINGLE.name();
    row[2] = JobPriority.NORMAL.persistedCode();
    row[3] = 3;
    row[4] = BackoffPolicy.NONE.name();
    row[5] = 0;
    row[6] = 60;
    row[11] = "example.Job"; // target_class
    row[12] = "run"; // method_name
    row[20] = now; // created_at
    row[22] = JobStatus.SUCCEEDED.name(); // terminal_status
    row[24] = 1; // total_attempts
    row[25] = now; // terminated_at
    row[26] = now; // execution_start_time
    row[27] = now; // execution_end_time
    return row;
  }
}
