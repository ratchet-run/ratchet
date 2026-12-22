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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import run.ratchet.store.entity.BatchMetricsEntity;
import run.ratchet.store.entity.JobExecutionEntity;
import run.ratchet.store.entity.JobExecutionEntity.ExecutionStatus;

/** Checks that native saves keep loaded entities current within the caller's transaction. */
public abstract class AbstractJpaManagedEntitySaveContract {
  private static final ThreadLocal<List<String>> STATEMENTS = new ThreadLocal<>();

  /** Returns the fixture shared by all store calls in a scenario. */
  protected abstract JpaContainerFixture fixture();

  /** Binds the batch id for a native query using the store's UUID representation. */
  protected abstract Object batchIdParam(UUID id);

  /** Returns whether the fixture registers the SQL recorder. */
  protected boolean recordsStatements() {
    return false;
  }

  /** Records SQL for assertions and returns the original statement for execution. */
  protected static String recordSql(String sql) {
    var statements = STATEMENTS.get();
    if (statements != null) {
      statements.add(StatementHints.strip(sql).strip().toLowerCase(Locale.ROOT));
    }
    return sql;
  }

  @BeforeEach
  @AfterEach
  void cleanStore() {
    fixture().cleanupStore();
  }

  @Test
  void metricsSavedFromTheLoadedInstanceStayCurrent() {
    var id = seedMetrics();
    var batches = fixture().batchStore();
    fixture()
        .runInTransaction(
            () -> {
              var loaded = batches.findBatchMetrics(id).orElseThrow();
              loaded.setSuccessCount(1);
              loaded.setFailureCount(1);
              var saved = new ArrayList<BatchMetricsEntity>();
              var statements = capture(() -> saved.add(batches.saveBatchMetrics(loaded)));
              verifyMetrics(id, loaded);
              if (recordsStatements()) {
                assertTrue(
                    statements.stream()
                        .noneMatch(sql -> sql.startsWith("update scheduler_batch_metrics")),
                    statements::toString);
              }
              assertSame(loaded, saved.get(0));
              changeAndFlush(loaded);
            });
    assertCounts(batches.findBatchMetrics(id).orElseThrow(), 2, 1);
  }

  @Test
  void metricsSavedFromASeparateCopyUpdateTheManagedInstance() {
    var id = seedMetrics();
    var batches = fixture().batchStore();
    fixture()
        .runInTransaction(
            () -> {
              var loaded = batches.findBatchMetrics(id).orElseThrow();
              var copy = metrics(id, 1, 1);
              var saved = batches.saveBatchMetrics(copy);
              verifyMetrics(id, loaded);
              assertSame(loaded, saved);
              changeAndFlush(loaded);
            });
    assertCounts(batches.findBatchMetrics(id).orElseThrow(), 2, 1);
  }

  @Test
  void metricsSavedWithNothingManagedReadNothingBack() {
    var id = seedMetrics();
    var batches = fixture().batchStore();
    fixture()
        .runInTransaction(
            () -> {
              var copy = metrics(id, 1, 1);
              var statements = capture(() -> batches.saveBatchMetrics(copy));
              assertStatementCount(statements, "scheduler_batch_metrics", 1);
              var found = batches.findBatchMetrics(id).orElseThrow();
              assertEquals(BatchMetricsEntity.class, found.getClass());
              var em = fixture().currentEntityManager();
              assertTrue(em.getEntityManagerFactory().getPersistenceUnitUtil().isLoaded(found));
              assertCounts(found, 1, 1);
            });
  }

  @Test
  void legacyExecutionSavedFromASeparateCopyUpdatesTheManagedInstance() {
    var copy = seedExecutionAndMakeSucceededCopy();
    var audit = fixture().auditStore();
    var jobId = copy.getJobId();
    fixture()
        .runInTransaction(
            () -> {
              var em = fixture().currentEntityManager();
              var managed = audit.findLatestExecution(jobId).orElseThrow();
              assertEquals(ExecutionStatus.RUNNING, managed.getStatus());
              var saved = audit.saveExecution(copy);
              assertEquals(
                  ExecutionStatus.SUCCEEDED,
                  audit.findLatestExecution(jobId).orElseThrow().getStatus());
              assertEquals(
                  ExecutionStatus.SUCCEEDED,
                  em.find(JobExecutionEntity.class, copy.getId()).getStatus());
              assertSame(managed, saved);
              managed.setNodeId("other-node");
              em.flush();
            });
    assertSavedExecution(copy, audit.findLatestExecution(jobId).orElseThrow());
  }

  @Test
  void legacyExecutionSavedFromTheLoadedInstanceStaysManaged() {
    var copy = seedExecutionAndMakeSucceededCopy();
    var audit = fixture().auditStore();
    var jobId = copy.getJobId();
    fixture()
        .runInTransaction(
            () -> {
              var em = fixture().currentEntityManager();
              var managed = audit.findLatestExecution(jobId).orElseThrow();
              managed.markSucceeded(copy.getEndedAt());
              var saved = audit.saveExecution(managed);
              assertTrue(em.contains(managed));
              assertSame(managed, saved);
              assertEquals(
                  ExecutionStatus.SUCCEEDED,
                  audit.findLatestExecution(jobId).orElseThrow().getStatus());
              managed.setNodeId("other-node");
              em.flush();
            });
    assertSavedExecution(copy, audit.findLatestExecution(jobId).orElseThrow());
  }

  @Test
  void legacyExecutionSavedWithNothingManagedReadsNothingBack() {
    var copy = seedExecutionAndMakeSucceededCopy();
    var audit = fixture().auditStore();
    fixture()
        .runInTransaction(
            () -> {
              var statements = capture(() -> audit.saveExecution(copy));
              assertStatementCount(statements, "scheduler_job_execution", 2);
            });
    assertEquals(
        ExecutionStatus.SUCCEEDED,
        audit.findLatestExecution(copy.getJobId()).orElseThrow().getStatus());
  }

  private UUID seedMetrics() {
    var id = fixture().store().create(fixture().newBatchParentJob()).getId();
    fixture().persistBatch(id, 3);
    fixture().batchStore().saveBatchMetrics(metrics(id, 0, 0));
    return id;
  }

  private static BatchMetricsEntity metrics(UUID id, int successes, int failures) {
    var metrics = new BatchMetricsEntity();
    metrics.setBatchId(id);
    metrics.setChildCount(3);
    metrics.setStartedAt(Instant.now());
    metrics.setSuccessCount(successes);
    metrics.setFailureCount(failures);
    return metrics;
  }

  private void verifyMetrics(UUID id, BatchMetricsEntity loaded) {
    var em = fixture().currentEntityManager();
    var found = fixture().batchStore().findBatchMetrics(id).orElseThrow();
    assertSame(loaded, found);
    assertCounts(found, 1, 1);
    var version =
        (Number)
            em.createNativeQuery("SELECT version FROM scheduler_batch_metrics WHERE batch_id = ?")
                .setParameter(1, batchIdParam(id))
                .getSingleResult();
    assertEquals(version.intValue(), found.getVersion());
  }

  private void changeAndFlush(BatchMetricsEntity loaded) {
    loaded.setSuccessCount(2);
    fixture().currentEntityManager().flush();
  }

  private static void assertCounts(BatchMetricsEntity metrics, int successes, int failures) {
    assertEquals(successes, metrics.getSuccessCount());
    assertEquals(failures, metrics.getFailureCount());
  }

  private JobExecutionEntity seedExecutionAndMakeSucceededCopy() {
    var jobId = fixture().store().create(fixture().newPendingJob()).getId();
    var start = JobExecutionEntity.start(jobId, 1, "node");
    // Whole milliseconds survive every column type, so the duration checks stay exact.
    start.setStartedAt(start.getStartedAt().truncatedTo(ChronoUnit.MILLIS));
    var original = fixture().auditStore().saveExecution(start);
    var copy = JobExecutionEntity.start(jobId, original.getAttempt(), original.getNodeId());
    copy.setId(original.getId());
    copy.setStartedAt(original.getStartedAt());
    copy.markSucceeded(original.getStartedAt().plusMillis(100));
    return copy;
  }

  private static void assertSavedExecution(JobExecutionEntity expected, JobExecutionEntity found) {
    assertEquals(ExecutionStatus.SUCCEEDED, found.getStatus());
    assertEquals("other-node", found.getNodeId());
    assertEquals(expected.getEndedAt().toEpochMilli(), found.getEndedAt().toEpochMilli());
    assertEquals(expected.getDurationMs(), found.getDurationMs());
  }

  private static List<String> capture(Runnable save) {
    var statements = new ArrayList<String>();
    STATEMENTS.set(statements);
    try {
      save.run();
      return statements;
    } finally {
      STATEMENTS.remove();
    }
  }

  private void assertStatementCount(List<String> statements, String table, int expected) {
    if (recordsStatements()) {
      assertEquals(
          expected,
          statements.stream().filter(sql -> sql.contains(table)).count(),
          statements::toString);
    }
  }
}
