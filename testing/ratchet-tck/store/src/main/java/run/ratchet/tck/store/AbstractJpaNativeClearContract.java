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

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import jakarta.persistence.Entity;
import jakarta.persistence.FlushModeType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import run.ratchet.store.entity.JobExecutionEntity;
import run.ratchet.store.entity.JobExecutionEntity.ExecutionStatus;
import run.ratchet.store.spi.ClaimExecutionAuditStore;

/** A native update and an ordinary application entity sharing a persistence context. */
public abstract class AbstractJpaNativeClearContract {
  private static final ThreadLocal<List<String>> STATEMENTS = new ThreadLocal<>();
  private static final String APP_UPDATE = "update ratchet_tck_clear_witness ";
  private static final String EXECUTION_UPDATE = "update scheduler_job_execution";
  private static final long WITNESS_ID = 1L;

  /** Returns a fixture with the witness table provisioned and a non-null label column. */
  protected abstract JpaContainerFixture fixture();

  protected static String recordSql(String sql) {
    var statements = STATEMENTS.get();
    if (statements != null) {
      statements.add(sql.strip().toLowerCase(Locale.ROOT));
    }
    return sql;
  }

  @BeforeEach
  void seedApplicationRecord() {
    fixture().cleanupStore();
    fixture().executeNativeSql("DELETE FROM ratchet_tck_clear_witness");
    fixture()
        .runInTransaction(() -> fixture().currentEntityManager().persist(new ApplicationRecord()));
  }

  @AfterEach
  void cleanStore() {
    fixture().cleanupStore();
  }

  @Test
  void staleExecutionCleanupFlushesSharedAutoStateBeforeItsUpdate() {
    UUID executionId = createExecution();
    verifyAutoFlushBefore(EXECUTION_UPDATE, this::closeStaleExecutions);
    assertEquals(ExecutionStatus.FAILED, executionStatus(executionId));
  }

  @Test
  void callerRollbackUndoesBothFlushedStateAndStaleExecutionCleanup() {
    UUID executionId = createExecution();
    var stop = new IllegalStateException("rollback test transaction");
    var statements =
        capture(
            () ->
                assertSame(
                    stop,
                    assertThrows(
                        IllegalStateException.class,
                        () ->
                            fixture()
                                .runInTransaction(
                                    () -> {
                                      dirtyApplicationRecord();
                                      closeStaleExecutions();
                                      throw stop;
                                    }))));
    assertFlushOrder(statements, EXECUTION_UPDATE);
    assertEquals("original", applicationLabel());
    assertEquals(ExecutionStatus.RUNNING, executionStatus(executionId));
  }

  @Test
  void failedApplicationFlushPreventsTheNativeUpdate() {
    UUID executionId = createExecution();
    var statements =
        capture(
            () ->
                assertThrows(
                    RuntimeException.class,
                    () ->
                        fixture()
                            .runInTransaction(
                                () -> {
                                  dirtyApplicationRecord().label = null;
                                  closeStaleExecutions();
                                })));
    assertTrue(
        statements.stream().anyMatch(sql -> sql.startsWith(APP_UPDATE)), statements::toString);
    assertFalse(
        statements.stream().anyMatch(sql -> sql.startsWith(EXECUTION_UPDATE)),
        statements::toString);
    assertEquals("original", applicationLabel());
    assertEquals(ExecutionStatus.RUNNING, executionStatus(executionId));
  }

  @Test
  void commitFlushModeKeepsPriorNativeCleanupTiming() {
    assertCleanupKeepsCommitFlushMode(createExecution(), ExecutionStatus.FAILED);
  }

  @Test
  void acceptedCancellationCleanupPreservesCommitFlushMode() {
    var store = fixture().store();
    var job = store.create(fixture().newPendingJob());
    assertTrue(store.tryPickUpJob(job.getId(), "abandoned-cancel"));
    var claim = store.findById(job.getId()).orElseThrow();
    var audit = store.capability(ClaimExecutionAuditStore.class).orElseThrow();
    UUID executionId = UUID.randomUUID();
    assertTrue(
        audit.beginClaimExecution(
            executionId, job.getId(), claim.getClaimSeq(), "abandoned-cancel", 1, Instant.now()));
    assertTrue(store.cancelJob(job.getId()));
    assertCleanupKeepsCommitFlushMode(executionId, ExecutionStatus.CANCELED);
  }

  private void assertCleanupKeepsCommitFlushMode(UUID executionId, ExecutionStatus expected) {
    var em = fixture().currentEntityManager();
    try {
      em.setFlushMode(FlushModeType.COMMIT);
      var statements =
          capture(
              () ->
                  fixture()
                      .runInTransaction(
                          () -> {
                            dirtyApplicationRecord();
                            closeStaleExecutions();
                          }));
      assertTrue(
          statements.stream().anyMatch(sql -> sql.startsWith(EXECUTION_UPDATE)),
          statements::toString);
      assertFalse(
          statements.stream().anyMatch(sql -> sql.startsWith(APP_UPDATE)), statements::toString);
      // The existing clear detaches an unflushed change when the caller chose COMMIT.
      assertEquals("original", applicationLabel());
      assertEquals(expected, executionStatus(executionId));
    } finally {
      em.setFlushMode(FlushModeType.AUTO);
    }
  }

  @Test
  void orphanRecoveryFlushesSharedAutoStateBeforeCandidateDiscovery() {
    var store = fixture().store();
    var job = store.create(fixture().newPendingJob());
    assertTrue(store.tryPickUpJob(job.getId(), "orphaned"));
    verifyAutoFlushBefore(
        "select job_id from scheduler_job_queue",
        () -> assertEquals(1, store.resetOrphanJobsForNode("orphaned", 3, 500).reset()));
  }

  protected final void verifyAutoFlushBefore(String nativePrefix, Runnable operation) {
    assertFalse(fixture().currentEntityManager().isJoinedToTransaction());
    var statements =
        capture(
            () ->
                fixture()
                    .runInTransaction(
                        () -> {
                          var em = fixture().currentEntityManager();
                          assertTrue(em.isJoinedToTransaction());
                          assertEquals(FlushModeType.AUTO, em.getFlushMode());
                          var applicationRecord = dirtyApplicationRecord();
                          operation.run();
                          assertFalse(em.contains(applicationRecord));
                        }));
    assertAll(
        () -> assertFlushOrder(statements, nativePrefix),
        () -> assertEquals("edited", applicationLabel()));
  }

  private ApplicationRecord dirtyApplicationRecord() {
    var record = fixture().currentEntityManager().find(ApplicationRecord.class, WITNESS_ID);
    record.label = "edited";
    return record;
  }

  private String applicationLabel() {
    return fixture().currentEntityManager().find(ApplicationRecord.class, WITNESS_ID).label;
  }

  private UUID createExecution() {
    var audit = fixture().auditStore();
    var job = fixture().store().create(fixture().newPendingJob());
    var execution = JobExecutionEntity.start(job.getId(), 1, "stale");
    execution.setStartedAt(Instant.parse("2020-01-02T03:04:05Z"));
    return audit.saveExecution(execution).getId();
  }

  private void closeStaleExecutions() {
    assertEquals(1, fixture().store().closeStaleExecutions(Instant.now().plusSeconds(60), 1));
  }

  private ExecutionStatus executionStatus(UUID id) {
    return fixture().currentEntityManager().find(JobExecutionEntity.class, id).getStatus();
  }

  private static List<String> capture(Runnable call) {
    List<String> statements = new ArrayList<>();
    STATEMENTS.set(statements);
    try {
      call.run();
      return statements;
    } finally {
      STATEMENTS.remove();
    }
  }

  private static void assertFlushOrder(List<String> statements, String nativePrefix) {
    int app = indexOf(statements, APP_UPDATE);
    int store = indexOf(statements, nativePrefix);
    assertTrue(app >= 0 && store > app, statements::toString);
  }

  private static int indexOf(List<String> statements, String prefix) {
    for (int i = 0; i < statements.size(); i++) {
      if (statements.get(i).startsWith(prefix)) {
        return i;
      }
    }
    return -1;
  }

  @Entity
  @Table(name = "ratchet_tck_clear_witness")
  public static class ApplicationRecord {
    @Id private long id = WITNESS_ID;
    private String label = "original";

    public ApplicationRecord() {}
  }
}
