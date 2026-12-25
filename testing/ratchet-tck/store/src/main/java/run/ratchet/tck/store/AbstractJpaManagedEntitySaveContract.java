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

import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import run.ratchet.store.entity.JobExecutionEntity;
import run.ratchet.store.entity.JobExecutionEntity.ExecutionStatus;

/** Checks that native saves keep loaded entities current within the caller's transaction. */
public abstract class AbstractJpaManagedEntitySaveContract {
  private static final ThreadLocal<List<String>> STATEMENTS = new ThreadLocal<>();

  /** Returns the fixture shared by all store calls in a scenario. */
  protected abstract JpaContainerFixture fixture();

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
              var writes = new ArrayList<JobExecutionEntity>();
              var statements = capture(() -> writes.add(audit.saveExecution(managed)));
              if (recordsStatements()) {
                assertEquals(
                    1L,
                    statements.stream()
                        .filter(sql -> sql.startsWith("update scheduler_job_execution"))
                        .count(),
                    statements::toString);
              }
              var saved = writes.get(0);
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

  @Test
  void bulkInsertKeepsTheCallersEntitiesManaged() {
    var jobId = seedExecutionAndMakeSucceededCopy().getJobId();
    var audit = fixture().auditStore();
    var job = fixture().newPendingJob();
    job.setBusinessKey("bulk-insert-shared-context");
    fixture()
        .runInTransaction(
            () -> {
              var em = fixture().currentEntityManager();
              var managed = audit.findLatestExecution(jobId).orElseThrow();
              managed.setNodeId("before-insert");
              fixture().store().bulkInsert(List.of(job));
              assertTrue(em.contains(managed));
              assertEquals("before-insert", managed.getNodeId());
              managed.setErrorMessage("after insert");
            });
    var saved = audit.findLatestExecution(jobId).orElseThrow();
    assertEquals("before-insert", saved.getNodeId());
    assertEquals("after insert", saved.getErrorMessage());
    assertTrue(fixture().store().findById(job.getId()).isPresent());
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
