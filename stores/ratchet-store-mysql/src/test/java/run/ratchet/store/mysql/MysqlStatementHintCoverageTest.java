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

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.JobStatus;
import run.ratchet.api.NodeTagFilter;
import run.ratchet.api.RecurringMisfirePolicy;
import run.ratchet.api.RecurringOverlapPolicy;
import run.ratchet.store.entity.BatchMetricsEntity;
import run.ratchet.store.entity.JobExecutionEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobLogEntity;
import run.ratchet.store.id.UuidV7Factory;
import run.ratchet.store.spi.JobRetryStore.FailedExecution;
import run.ratchet.store.spi.RecurringExecutionPlan;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.store.spi.RecurringJobStore.ArchiveReason;
import run.ratchet.store.spi.ResourcePermitStore.AcquireResult;
import run.ratchet.tck.store.StatementHintAudit;

@Isolated
class MysqlStatementHintCoverageTest {
  private static final String NODE = "hint-node";
  private static final String LOG_SQL =
      """
      SELECT command_type, CONVERT(argument USING utf8mb4)
      FROM mysql.general_log
      WHERE command_type IN ('Query', 'Execute')
        AND user_host LIKE 'ratchet[ratchet]%'
      ORDER BY event_time
      """;

  @Test
  void allWritesAndLockingReadsCarryTheHint() throws SQLException {
    assumeTrue(MysqlTestFixture.MARIADB && MysqlTestFixture.snapshotHint());
    try (var root = openRoot();
        var admin = root.createStatement()) {
      try (var variables = admin.executeQuery("SHOW VARIABLES LIKE 'innodb_snapshot_isolation'")) {
        assumeTrue(variables.next());
      }
      var fixture = new MysqlTestFixture();
      fixture.cleanupStore();
      try {
        assertAll(() -> recordWorkload(admin, fixture), () -> checkStatements(admin));
      } finally {
        fixture.cleanupStore();
      }
    }
  }

  private static Connection openRoot() {
    try {
      return DriverManager.getConnection(
          MysqlTestFixture.jdbcUrl(), "root", MysqlTestFixture.password());
    } catch (SQLException failure) {
      throw new IllegalStateException(
          "Cannot access MariaDB as root with the Testcontainers app password to audit the general"
              + " log",
          failure);
    }
  }

  private static void recordWorkload(Statement admin, MysqlTestFixture fixture)
      throws SQLException {
    String output;
    try (var rows = admin.executeQuery("SELECT @@GLOBAL.log_output")) {
      rows.next();
      output = rows.getString(1);
    }
    try {
      admin.execute("SET GLOBAL log_output = 'TABLE'");
      admin.execute("TRUNCATE TABLE mysql.general_log");
      admin.execute("SET GLOBAL general_log = 1");
      successfulJob(fixture);
      retryAndFail(fixture);
      controlsAndRecovery(fixture);
      recurring(fixture);
      batch(fixture);
    } finally {
      try {
        admin.execute("SET GLOBAL general_log = 0");
      } finally {
        admin.execute("SET GLOBAL log_output = '" + output + "'");
      }
    }
  }

  private static void checkStatements(Statement admin) throws SQLException {
    var missing =
        new TreeSet<>(
            List.of(
                "scheduler_job",
                "scheduler_job_queue",
                "scheduler_job_tag",
                "scheduler_recurring_job",
                "scheduler_batch",
                "scheduler_batch_metrics",
                "scheduler_resource_permit",
                "scheduler_job_execution",
                "scheduler_job_log",
                "scheduler_lock",
                "scheduler_node"));
    var offenders = new ArrayList<String>();
    try (var rows = admin.executeQuery(LOG_SQL)) {
      while (rows.next()) {
        String sql = rows.getString(2);
        switch (StatementHintAudit.classify(sql)) {
          case HINTED -> StatementHintAudit.hintedWriteTable(sql).ifPresent(missing::remove);
          case UNHINTED_WRITE -> offenders.add(sql.substring(0, Math.min(300, sql.length())));
          case PLAIN_READ, IGNORED -> {}
        }
      }
    }
    assertAll(
        () ->
            assertTrue(offenders.isEmpty(), () -> "Unhinted SQL\n" + String.join("\n", offenders)),
        () -> assertTrue(missing.isEmpty(), () -> "Missing hinted writes to " + missing));
  }

  private static void successfulJob(MysqlTestFixture fixture) {
    var store = fixture.store();
    var permits = fixture.resourcePermitStore();
    permits.configureResource("worker", 2, 1000, "test");
    var job = fixture.newPendingJob("a", "b");
    job.setBusinessKey("hint-key");
    job.setIdempotencyKey("hint-once");
    job.setResourceName("worker");
    var id = store.create(job).getId();
    var claimed = store.claimNextBatch(1, NODE).get(0);
    assertEquals(id, claimed.getId());
    long seq = claimed.getClaimSeq();
    assertEquals(AcquireResult.ACQUIRED, permits.tryAcquirePermit("worker", id, seq, NODE));
    permits.releasePermit("worker", id, seq);

    var audit = fixture.auditStore();
    audit.saveExecution(JobExecutionEntity.start(id, 1, NODE));
    fixture.runInTransaction(
        () -> {
          var saved = audit.findLatestExecution(id).orElseThrow();
          saved.markSucceeded();
          audit.saveExecution(saved);
          audit.findLatestExecution(id).orElseThrow();
        });
    Instant now = Instant.now();
    audit.appendLog(new JobLogEntity(id, now.minusSeconds(60), JobLogEntity.LogLevel.INFO, "done"));
    assertEquals(1, audit.purgeLogsOlderThan(now));
    assertTrue(store.markJobSucceeded(id, "{}", String.class.getName(), now, now, 0L, 0L));
    assertEquals(1, fixture.archiveStore().archiveAndDeleteJobsBatch(List.of(id), "done", NODE));
  }

  private static void retryAndFail(MysqlTestFixture fixture) {
    var store = fixture.store();
    var job = fixture.newPendingJob();
    job.setMaxRetries(1);
    var id = store.create(job).getId();
    long seq = store.claimNextBatch(1, NODE).get(0).getClaimSeq();
    var claims = fixture.claimExecutionAuditStore();
    var execution = UUID.randomUUID();
    var started = Instant.now().minusSeconds(30).truncatedTo(ChronoUnit.SECONDS);
    assertTrue(claims.beginClaimExecution(execution, id, seq, NODE, 1, started));
    assertTrue(
        claims.finishFailedExecution(
            new FailedExecution(
                execution,
                id,
                1,
                NODE,
                started,
                started.plusSeconds(2),
                "timeout",
                "expired",
                true),
            seq));
    assertTrue(store.scheduleJobRetry(id, "timeout", started.plusSeconds(5), 1, seq));
    var retry = store.claimNextBatch(1, NODE).get(0);
    assertEquals(id, retry.getId());
    assertTrue(store.markJobFailedTerminal(id, "failed", 2, retry.getClaimSeq()));
  }

  private static void controlsAndRecovery(MysqlTestFixture fixture) {
    var store = fixture.store();
    var id = store.create(fixture.newPendingJob()).getId();
    fixture.propertyStore().putProperty(id, "name", "test");
    fixture.stateStore().initState(id, "test", "{}");
    assertTrue(store.transitionToPaused(id, JobStatus.PENDING));
    assertEquals(JobStatus.PENDING, store.transitionFromPausedAtomic(id));
    assertTrue(store.cancelJob(id));
    store.create(fixture.newPendingJob("stop"));
    assertEquals(1, store.cancelJobsByTag("stop"));

    var locks = fixture.lockStore();
    assertTrue(locks.tryLock("audit", Duration.ofMinutes(1), NODE));
    locks.unlock("audit", NODE);
    var now = Instant.now();
    store.upsertHeartbeat("inactive", now.minusSeconds(3600));
    var waiting = fixture.newPendingJob();
    waiting.setStatus(JobStatus.WAITING);
    waiting.setSignalKey("approval");
    waiting.setSignalTimeout(now.plusSeconds(600));
    var waitingId = store.create(waiting).getId();
    assertEquals(
        1,
        fixture
            .signalStore()
            .deliverSignalById(
                waitingId, "{}", null, "APPROVED", null, NODE, now, UUID.randomUUID().toString()));
    assertTrue(store.tryPickUpJob(waitingId, "inactive"));
    assertEquals(1, store.resetOrphanJobsForNode("inactive", 3, 10).reset());
    assertEquals(1, store.deleteInactiveNodesSince(now.minusSeconds(1800)));
  }

  private static void recurring(MysqlTestFixture fixture) {
    var recurring = fixture.recurringStore();
    var id = UuidV7Factory.create();
    var due = Instant.now().minusSeconds(60).truncatedTo(ChronoUnit.MILLIS);
    var definition =
        new RecurringJobDefinition(
            id,
            "0 * * * * ?",
            "UTC",
            due,
            false,
            null,
            2,
            0,
            BackoffPolicy.NONE,
            0,
            0,
            fixture.newPendingJob().getPayload(),
            null,
            null,
            "master",
            null,
            null,
            due,
            null,
            false,
            RecurringMisfirePolicy.defaults(),
            RecurringOverlapPolicy.ALLOW);
    recurring.createRecurring(definition, List.of("first"));
    assertTrue(recurring.updateRecurring(id, definition, List.of("second")));
    recurring
        .replaceRecurringTags(recurring.getRecurring(id).orElseThrow(), List.of("third"))
        .orElseThrow();
    var claim = fixture.claimDueMasters(1, NODE, NodeTagFilter.NONE).get(0);
    var child = fixture.newPendingJob();
    child.setRecurringMasterId(id);
    recurring.commitRecurringExecutions(
        List.of(new RecurringExecutionPlan(claim, List.of(child), due.plusSeconds(3600))));
    assertTrue(fixture.store().findById(child.getId()).isPresent());
    assertTrue(recurring.cancelRecurringAndArchive(id, ArchiveReason.CANCELED));
  }

  private static void batch(MysqlTestFixture fixture) {
    var store = fixture.store();
    var batches = fixture.batchStore();
    var id = store.create(fixture.newBatchParentJob()).getId();
    fixture.persistBatch(id, 2);
    var now = Instant.now();
    var metrics = new BatchMetricsEntity();
    metrics.setBatchId(id);
    metrics.setStartedAt(now);
    metrics.setChildCount(2);
    metrics.setSuccessCount(0);
    metrics.setFailureCount(0);
    batches.saveBatchMetrics(metrics);
    fixture.runInTransaction(
        () -> {
          var loaded = batches.findBatchMetrics(id).orElseThrow();
          loaded.setSuccessCount(1);
          batches.saveBatchMetrics(loaded);
          assertEquals(1, batches.findBatchMetrics(id).orElseThrow().getSuccessCount());
        });
    fixture.runInTransaction(
        () -> {
          var loaded = batches.findBatchMetrics(id).orElseThrow();
          batches.saveBatchMetrics(metrics);
          assertEquals(0, loaded.getSuccessCount());
        });
    for (int i = 0; i < 2; i++) {
      var child = fixture.newPendingJob();
      child.setJobType(JobExecutionType.BATCH_CHILD);
      child.setDependsOn(id);
      var childId = store.create(child).getId();
      assertTrue(store.tryPickUpJob(childId, NODE));
      fixture.runInTransaction(
          () -> {
            batches.findBatchById(id).orElseThrow();
            assertTrue(
                store.markJobSucceededAndUpdateBatch(
                    childId, "{}", String.class.getName(), now, now.plusMillis(10), 10L, 0L, id));
            batches.addChildExecutionTime(id, 10L);
            batches.findBatchById(id).orElseThrow();
          });
    }
    assertTrue(batches.markBatchCompleteIfReady(id));
    batches.finalizeBatchMetrics(id);
  }
}
