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

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobStatus;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.store.converter.EncryptionHolder;
import run.ratchet.store.entity.JobExecutionEntity;
import run.ratchet.store.entity.JobExecutionEntity.ExecutionStatus;
import run.ratchet.store.entity.JobLogEntity;
import run.ratchet.store.spi.JobAuditStore;
import run.ratchet.store.spi.JobRetryStore.FailedExecution;
import run.ratchet.store.util.EncryptionEnvelope;
import run.ratchet.tck.store.AbstractPayloadEncryptionStoreContract.RecordingEngine;
import run.ratchet.tck.store.AbstractPayloadEncryptionStoreContract.SingleKeyProvider;

/** Base contract tests for {@code JobAuditStore} (execution history and per-job logs). */
public abstract class AbstractJobAuditStoreContract implements JobStoreContractFixture {

  @BeforeEach
  @AfterEach
  void cleanupAuditFixture() {
    EncryptionHolder.disable();
    cleanupStore();
  }

  @Test
  void saveAndFindExecutions_roundTrips() {
    var job = persist(newPendingJob());

    var exec = JobExecutionEntity.start(job.getId(), 1, "node-1");
    auditStore().saveExecution(exec);

    var executions =
        auditStore().findExecutionsByJobId(job.getId(), JobAuditStore.DEFAULT_PAGE_LIMIT, 0);

    assertEquals(1, executions.size(), "findExecutionsByJobId should return the saved execution");
    assertEquals(job.getId(), executions.get(0).getJobId());
  }

  @Test
  void replayedFailureClosesOnlyTheOriginalExecutionOnce() {
    var claims = claimExecutionAuditStore();
    var history = auditStore();
    var jobId = store().create(newPendingJob()).getId();
    var started = Instant.now().minusSeconds(30).truncatedTo(ChronoUnit.SECONDS);
    String owner = "failure-owner";
    assertTrue(store().tryPickUpJob(jobId, owner));
    var original = store().findById(jobId).orElseThrow();
    long sequence = original.getClaimSeq();
    var id = UUID.randomUUID();
    var failure =
        new FailedExecution(
            id, jobId, 1, owner, started, started.plusSeconds(2), "timeout", "expired", true);

    // An uncertain start may have left no row. A finish cannot create one.
    assertFalse(claims.finishFailedExecution(failure, sequence));
    assertEquals(0, history.countExecutionAttempts(jobId));
    assertTrue(claims.beginClaimExecution(id, jobId, sequence, owner, 1, started));
    assertTrue(store().releaseClaim(jobId, null, started, original.getAttempts(), sequence));
    assertTrue(store().tryPickUpJob(jobId, owner));
    var replacement = store().findById(jobId).orElseThrow();
    var nextId = UUID.randomUUID();
    assertTrue(replacement.getClaimSeq() > sequence);
    assertTrue(
        claims.beginClaimExecution(
            nextId, jobId, replacement.getClaimSeq(), owner, 1, started.plusSeconds(3)));

    // The owner and attempt number are the same. Only the exact execution and claim can match.
    assertFalse(claims.finishFailedExecution(failure, replacement.getClaimSeq()));
    assertTrue(claims.finishFailedExecution(failure, sequence));
    // The first write committed but its caller lost the reply.
    assertFalse(claims.finishFailedExecution(failure, sequence));

    var rows = history.findExecutionsByJobId(jobId, 10, 0);
    assertEquals(2, rows.size());
    var failed = rows.stream().filter(row -> id.equals(row.getId())).findFirst().orElseThrow();
    assertEquals(ExecutionStatus.FAILED, failed.getStatus());
    assertEquals(started, failed.getStartedAt());
    assertEquals(failure.endedAt(), failed.getEndedAt());
    assertEquals(2_000L, failed.getDurationMs());
    assertEquals(failure.errorClass(), failed.getErrorClass());
    assertEquals(failure.errorMessage(), failed.getErrorMessage());
    var running = rows.stream().filter(row -> nextId.equals(row.getId())).findFirst().orElseThrow();
    assertEquals(ExecutionStatus.RUNNING, running.getStatus());
    assertNull(running.getEndedAt());
    var current = store().findById(jobId).orElseThrow();
    assertEquals(replacement.getClaimSeq(), current.getClaimSeq());
    assertEquals(original.getAttempts(), current.getAttempts());
  }

  @Test
  void findLatestExecution_returnsNewest() {
    var job = persist(newPendingJob());

    var first = JobExecutionEntity.start(job.getId(), 1, "node-1");
    auditStore().saveExecution(first);

    var second = JobExecutionEntity.start(job.getId(), 2, "node-1");
    auditStore().saveExecution(second);

    var latest = auditStore().findLatestExecution(job.getId());

    assertTrue(latest.isPresent(), "findLatestExecution should return a result");
    assertEquals(2, latest.get().getAttempt(), "Latest execution should be the second attempt");
  }

  @Test
  void countExecutionAttempts_returnsCorrectCount() {
    var job = persist(newPendingJob());

    auditStore().saveExecution(JobExecutionEntity.start(job.getId(), 1, "node-1"));
    auditStore().saveExecution(JobExecutionEntity.start(job.getId(), 2, "node-1"));
    auditStore().saveExecution(JobExecutionEntity.start(job.getId(), 3, "node-1"));

    int count = auditStore().countExecutionAttempts(job.getId());

    assertEquals(3, count, "countExecutionAttempts should return 3 after saving 3 executions");
  }

  @Test
  void findExecutionsByJobId_returnsRequestedPage() {
    var job = persist(newPendingJob());

    auditStore().saveExecution(JobExecutionEntity.start(job.getId(), 1, "node-1"));
    auditStore().saveExecution(JobExecutionEntity.start(job.getId(), 2, "node-1"));
    auditStore().saveExecution(JobExecutionEntity.start(job.getId(), 3, "node-1"));

    var executions = auditStore().findExecutionsByJobId(job.getId(), 2, 1);

    assertEquals(2, executions.size(), "paged execution lookup should return the requested window");
    assertEquals(2, executions.get(0).getAttempt(), "page should preserve attempt ordering");
    assertEquals(3, executions.get(1).getAttempt(), "page should preserve attempt ordering");
  }

  @Test
  void findExecutionsByJobId_zeroLimit_returnsEmptyPage() {
    var job = persist(newPendingJob());
    auditStore().saveExecution(JobExecutionEntity.start(job.getId(), 1, "node-1"));

    var executions = auditStore().findExecutionsByJobId(job.getId(), 0, 0);

    assertTrue(executions.isEmpty(), "limit=0 should return an empty execution page");
  }

  @Test
  void findExecutionsByJobId_unknownJob_returnsEmpty() {
    var executions =
        auditStore()
            .findExecutionsByJobId(
                new UUID(0L, Long.MAX_VALUE), JobAuditStore.DEFAULT_PAGE_LIMIT, 0);

    assertTrue(executions.isEmpty(), "findExecutionsByJobId for unknown job should return empty");
  }

  @Test
  void findLatestExecution_unknownJob_returnsEmpty() {
    var latest = auditStore().findLatestExecution(new UUID(0L, Long.MAX_VALUE));

    assertTrue(latest.isEmpty(), "findLatestExecution for unknown job should return empty");
  }

  @Test
  void countExecutionAttempts_noExecutions_returnsZero() {
    var job = persist(newPendingJob());

    int count = auditStore().countExecutionAttempts(job.getId());

    assertEquals(0, count, "countExecutionAttempts with no executions should return 0");
  }

  @Test
  void saveExecution_multipleJobs_isolatedByJobId() {
    var jobA = persist(newPendingJob());
    var jobB = persist(newPendingJob());

    auditStore().saveExecution(JobExecutionEntity.start(jobA.getId(), 1, "node-1"));
    auditStore().saveExecution(JobExecutionEntity.start(jobA.getId(), 2, "node-1"));
    auditStore().saveExecution(JobExecutionEntity.start(jobB.getId(), 1, "node-1"));

    assertEquals(
        2,
        auditStore()
            .findExecutionsByJobId(jobA.getId(), JobAuditStore.DEFAULT_PAGE_LIMIT, 0)
            .size(),
        "Job A should have 2 executions");
    assertEquals(
        1,
        auditStore()
            .findExecutionsByJobId(jobB.getId(), JobAuditStore.DEFAULT_PAGE_LIMIT, 0)
            .size(),
        "Job B should have 1 execution");
  }

  @Test
  void appendLogs_persistsLogEntry() {
    var saved = persist(newPendingJob());

    JobLogEntity log =
        new JobLogEntity(
            saved.getId(), Instant.now(), JobLogEntity.LogLevel.INFO, "test log message");

    assertDoesNotThrow(() -> auditStore().appendLogs(List.of(log)), "appendLogs should not throw");
  }

  @Test
  void purgeLogsOlderThan_deletesOldLogs() {
    var saved = persist(newPendingJob());

    JobLogEntity log =
        new JobLogEntity(
            saved.getId(),
            Instant.now().minusSeconds(3600),
            JobLogEntity.LogLevel.INFO,
            "old log message");
    auditStore().appendLogs(List.of(log));

    int purged = auditStore().purgeLogsOlderThan(Instant.now().minusSeconds(1800));

    assertEquals(1, purged, "purgeLogsOlderThan should delete the old log entry");
  }

  @Test
  void purgeLogsOlderThan_preservesRecentLogs() {
    var saved = persist(newPendingJob());

    JobLogEntity recentLog =
        new JobLogEntity(saved.getId(), Instant.now(), JobLogEntity.LogLevel.INFO, "recent log");
    auditStore().appendLogs(List.of(recentLog));

    int purged = auditStore().purgeLogsOlderThan(Instant.now().minusSeconds(3600));

    assertEquals(0, purged, "purgeLogsOlderThan should not delete recent logs");
  }

  @Test
  void purgeLogsOlderThan_emptyStore_returnsZero() {
    int purged = auditStore().purgeLogsOlderThan(Instant.now());

    assertEquals(0, purged, "purgeLogsOlderThan on empty store should return 0");
  }

  @Test
  void appendLogs_multipleEntries_allPersisted() {
    var saved = persist(newPendingJob());
    Instant oldTime = Instant.now().minusSeconds(7200);

    for (int i = 0; i < 3; i++) {
      JobLogEntity log =
          new JobLogEntity(saved.getId(), oldTime, JobLogEntity.LogLevel.INFO, "log entry " + i);
      auditStore().appendLogs(List.of(log));
    }

    int purged = auditStore().purgeLogsOlderThan(Instant.now().minusSeconds(3600));

    assertEquals(3, purged, "All 3 old log entries should be purged");
  }

  @Test
  void appendLogs_differentJobs_isolatedByJobId() {
    var jobA = persist(newPendingJob());
    var jobB = persist(newPendingJob());
    Instant oldTime = Instant.now().minusSeconds(7200);

    JobLogEntity logA =
        new JobLogEntity(jobA.getId(), oldTime, JobLogEntity.LogLevel.INFO, "log for job A");
    auditStore().appendLogs(List.of(logA));

    JobLogEntity logB =
        new JobLogEntity(
            jobB.getId(), Instant.now(), JobLogEntity.LogLevel.INFO, "recent log for job B");
    auditStore().appendLogs(List.of(logB));

    int purged = auditStore().purgeLogsOlderThan(Instant.now().minusSeconds(3600));

    assertEquals(1, purged, "Only the old log entry (job A) should be purged");
  }

  @Test
  void appendLogs_withMdcMap_persistsContext() {
    var saved = persist(newPendingJob());

    JobLogEntity log =
        new JobLogEntity(
            saved.getId(),
            Instant.now(),
            JobLogEntity.LogLevel.INFO,
            "log with MDC",
            Map.of("traceId", "abc-123", "spanId", "def-456"));

    assertDoesNotThrow(
        () -> auditStore().appendLogs(List.of(log)), "appendLogs with MDC map should not throw");
  }

  @Test
  void appendLogs_allLogLevels_persists() {
    var saved = persist(newPendingJob());

    for (JobLogEntity.LogLevel level : JobLogEntity.LogLevel.values()) {
      JobLogEntity log =
          new JobLogEntity(saved.getId(), Instant.now(), level, "test " + level.name());
      assertDoesNotThrow(
          () -> auditStore().appendLogs(List.of(log)),
          "appendLogs should accept " + level.name() + " level");
    }
  }

  @Test
  void groupSkipsMissingJobsAndPagesByTimestampThenUnsignedId() {
    var audit = auditStore();
    var a = persist(newPendingJob()).getId();
    var b = persist(newPendingJob()).getId();
    var time = Instant.now().truncatedTo(ChronoUnit.SECONDS);
    var low = line(a, time, "low");
    low.setId(new UUID(1, -1));
    var high = line(a, time, "high");
    high.setId(new UUID(Long.MIN_VALUE, 0));
    var early = line(a, time.minusSeconds(1), "early");
    assertEquals(0, audit.appendLogs(List.of()));
    assertEquals(
        4,
        audit.appendLogs(
            List.of(
                high, line(UUID.randomUUID(), time, "gone"), line(b, time, "other"), early, low)));
    assertEquals(
        List.of("early", "low", "high"),
        audit.findLogsByJobId(a, 5, 0).stream().map(JobLogEntity::getMessage).toList());
    assertEquals(low.getId(), audit.findLogsByJobId(a, 1, 1).get(0).getId());
    assertTrue(audit.findLogsByJobId(a, 0, 0).isEmpty());
    assertTrue(audit.findLogsByJobId(a, 1, 3).isEmpty());
    assertTrue(audit.findLogsByJobId(UUID.randomUUID(), 1, 0).isEmpty());
    assertEquals("other", audit.findLogsByJobId(b, 1, 0).get(0).getMessage());
  }

  @Test
  void replayCountsSavedLinesAndAddsOnlyNewOnes() {
    var audit = auditStore();
    var id = persist(newPendingJob()).getId();
    var now = Instant.now();
    var a = line(id, now, "a");
    var b = line(id, now.plusSeconds(1), "b");
    var group = List.of(a, b);
    assertEquals(2, audit.appendLogs(group));
    assertEquals(2, audit.appendLogs(group));
    assertEquals(2, audit.findLogsByJobId(id, 10, 0).size());
    assertEquals(3, audit.appendLogs(List.of(b, line(id, now.plusSeconds(2), "c"), a)));
    assertEquals(
        List.of("a", "b", "c"),
        audit.findLogsByJobId(id, 10, 0).stream().map(JobLogEntity::getMessage).toList());
  }

  @Test
  void emptyMessageRoundTrips() {
    var audit = auditStore();
    var id = persist(newPendingJob()).getId();
    assertEquals(
        2,
        audit.appendLogs(
            List.of(line(id, Instant.now().minusSeconds(1), ""), line(id, Instant.now(), " "))));
    assertEquals(
        List.of("", " "),
        audit.findLogsByJobId(id, 2, 0).stream().map(JobLogEntity::getMessage).toList());
  }

  protected static JobLogEntity line(UUID jobId, Instant time, String message) {
    return new JobLogEntity(jobId, time, JobLogEntity.LogLevel.WARN, message);
  }

  @Test
  void deletingJobsRemovesOnlyTheirLogs() {
    var a = persist(newPendingJob()).getId();
    var b = persist(newPendingJob()).getId();
    var now = Instant.now();
    assertEquals(2, auditStore().appendLogs(List.of(line(a, now, "a"), line(b, now, "b"))));
    store().delete(a);
    assertTrue(auditStore().findLogsByJobId(a, 1, 0).isEmpty());
    assertEquals(1, auditStore().findLogsByJobId(b, 1, 0).size());
    assertEquals(1, store().deleteJobsByIds(List.of(b)));
    assertEquals(0, auditStore().appendLogs(List.of(line(a, now, "late"), line(b, now, "late"))));
    assertEquals(0, auditStore().purgeLogsOlderThan(now.plusSeconds(10)));
  }

  @Test
  void dlqCleanupDeletesSavedLines() {
    var id = persist(newPendingJob()).getId();
    var now = Instant.now();
    assertEquals(1, auditStore().appendLogs(List.of(line(id, now, "failed"))));
    assertTrue(store().compareAndSwapStatus(id, JobStatus.PENDING, JobStatus.RUNNING, null));
    assertTrue(store().markJobFailedTerminal(id, "failure", 1, null));
    assertEquals(1, store().deleteDlqOlderThan(now.plusSeconds(60)));
    assertEquals(0, auditStore().purgeLogsOlderThan(now.plusSeconds(60)));
  }

  @Test
  void appendAcrossChunksSurvivesConcurrentBulkDelete() throws Exception {
    var audit = auditStore();
    var first = persist(newPendingJob()).getId();
    var second = persist(newPendingJob()).getId();
    var live = persist(newPendingJob()).getId();
    var now = Instant.now();
    var lines =
        IntStream.range(0, 303)
            .mapToObj(i -> line(List.of(second, live, first).get(i % 3), now, "line " + i))
            .toList();
    var start = new CyclicBarrier(2);
    var pool = Executors.newFixedThreadPool(2);
    try {
      var append =
          pool.submit(
              () -> {
                start.await(10, TimeUnit.SECONDS);
                for (int attempt = 1; ; attempt++) {
                  try {
                    return audit.appendLogs(lines);
                  } catch (RatchetTransientStoreException failure) {
                    if (attempt == 3) throw failure;
                  }
                }
              });
      var delete =
          pool.submit(
              () -> {
                start.await(10, TimeUnit.SECONDS);
                return store().deleteJobsByIds(List.of(first, second));
              });
      assertEquals(2, delete.get(30, TimeUnit.SECONDS));
      int saved = append.get(30, TimeUnit.SECONDS);
      assertTrue(saved == 101 || saved == 303);
      assertEquals(101, audit.findLogsByJobId(live, 303, 0).size());
      assertEquals(101, audit.purgeLogsOlderThan(now.plusSeconds(60)));
    } finally {
      pool.shutdownNow();
      assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
    }
  }

  @Test
  void archiveRemovesLogsAndRejectsLateLines() {
    var id = persist(newPendingJob()).getId();
    var now = Instant.now();
    assertEquals(1, auditStore().appendLogs(List.of(line(id, now, "before"))));
    store().compareAndSwapStatus(id, JobStatus.PENDING, JobStatus.RUNNING, null);
    store()
        .markJobSucceeded(id, null, null, Instant.EPOCH, Instant.EPOCH.plusSeconds(1), 100L, 50L);
    assertEquals(1, archiveStore().archiveAndDeleteJobsBatch(List.of(id), "tck", "tck-node"));
    assertEquals(0, auditStore().appendLogs(List.of(line(id, now, "late"))));
    assertTrue(auditStore().findLogsByJobId(id, 1, 0).isEmpty());
    assertEquals(0, auditStore().purgeLogsOlderThan(now.plusSeconds(10)));
  }

  public record RawLog(String message, String mdc) {}

  protected abstract RawLog rawLog(UUID id) throws SQLException;

  protected static RawLog readSqlLog(Connection connection, UUID id) throws SQLException {
    try (connection;
        var query =
            connection.prepareStatement(
                "SELECT message, mdc FROM scheduler_job_log WHERE log_id = ?")) {
      if ("PostgreSQL".equals(connection.getMetaData().getDatabaseProductName())) {
        query.setObject(1, id);
      } else {
        query.setBytes(
            1,
            ByteBuffer.allocate(16)
                .putLong(id.getMostSignificantBits())
                .putLong(id.getLeastSignificantBits())
                .array());
      }
      try (var rows = query.executeQuery()) {
        assertTrue(rows.next());
        return new RawLog(rows.getString(1), rows.getString(2));
      }
    }
  }

  private void assertEncryptedLog(JobLogEntity log) throws SQLException {
    var raw = rawLog(log.getId());
    assertNotEquals(log.getMessage(), raw.message());
    assertTrue(EncryptionEnvelope.isFramed(raw.message()));
    assertNotEquals(log.getMdcJson(), raw.mdc());
    assertTrue(raw.mdc().startsWith("\"" + EncryptionEnvelope.MARKER));
  }

  @Test
  void logsRespectBothStoredAndCapturedOptIn() throws SQLException {
    var engine = new RecordingEngine();
    EncryptionHolder.install(
        List.of(engine), RecordingEngine.ALGORITHM_ID, new SingleKeyProvider(), false);
    var job = newPendingJob();
    job.setEncryptedPayload(true);
    var opted = persist(job).getId();
    var plain = persist(newPendingJob()).getId();
    var now = Instant.now();
    var log =
        new JobLogEntity(opted, now, JobLogEntity.LogLevel.INFO, "secret", Map.of("token", "abc"));
    var captured =
        new JobLogEntity(
            plain, now, JobLogEntity.LogLevel.INFO, "captured", Map.of("source", "worker"), true);
    var clear = line(plain, now, "clear");
    assertEquals(3, auditStore().appendLogs(List.of(log, captured, clear)));
    assertEncryptedLog(log);
    assertEncryptedLog(captured);
    assertEquals("clear", rawLog(clear.getId()).message());
    assertTrue(
        engine.encryptedPlaintexts.containsAll(List.of("secret", log.getMdcJson(), "captured")));
    assertFalse(engine.encryptedPlaintexts.contains("clear"));
    int before = engine.decryptCount.get();
    var read = auditStore().findLogsByJobId(opted, 1, 0).get(0);
    assertEquals("secret", read.getMessage());
    assertEquals(log.getMdc(), read.getMdc());
    assertEquals(before + 2, engine.decryptCount.get());
  }

  @Test
  void globalEncryptionProtectsBothLogValues() throws SQLException {
    var id = persist(newPendingJob()).getId();
    var engine = new RecordingEngine();
    EncryptionHolder.install(
        List.of(engine), RecordingEngine.ALGORITHM_ID, new SingleKeyProvider(), true);
    var log =
        new JobLogEntity(
            id,
            Instant.now(),
            JobLogEntity.LogLevel.INFO,
            largeAuditText(),
            Map.of("key", "value"));
    assertEquals(1, auditStore().appendLogs(List.of(log)));
    assertEncryptedLog(log);
    assertTrue(engine.encryptedPlaintexts.containsAll(List.of(log.getMessage(), log.getMdcJson())));
    var read = auditStore().findLogsByJobId(id, 1, 0).get(0);
    assertEquals(log.getMessage(), read.getMessage());
    assertEquals(log.getMdc(), read.getMdc());
  }

  private static String largeAuditText() {
    return "é".repeat(256 * 1024 / 2);
  }

  @Test
  void saveExecution_roundTripsMultibyteErrorAtCharacterLimit() {
    var job = persist(newPendingJob());
    String error = "€".repeat(65535);
    var execution = JobExecutionEntity.start(job.getId(), 1, "node-1");
    execution.markFailed(IllegalStateException.class.getName(), error);
    auditStore().saveExecution(execution);
    assertEquals(
        error, auditStore().findLatestExecution(job.getId()).orElseThrow().getErrorMessage());
  }

  @Test
  void saveExecution_updatesReturnedExecutionInPlace() {
    var job = persist(newPendingJob());
    var saved = auditStore().saveExecution(JobExecutionEntity.start(job.getId(), 1, "node-1"));
    var id = saved.getId();
    assertNotNull(id);

    saved.markSucceeded();
    var updated = auditStore().saveExecution(saved);

    assertEquals(id, updated.getId());
    assertEquals(1, auditStore().countExecutionAttempts(job.getId()));
    var latest = auditStore().findLatestExecution(job.getId()).orElseThrow();
    assertEquals(id, latest.getId());
    assertEquals(ExecutionStatus.SUCCEEDED, latest.getStatus());
  }

  @Test
  void saveExecution_updatesLargeMultibyteError() {
    var job = persist(newPendingJob());
    var execution = JobExecutionEntity.start(job.getId(), 1, "node-1");
    auditStore().saveExecution(execution);

    String error = largeAuditText();
    execution.markFailed(IllegalStateException.class.getName(), error);
    // markFailed truncates at 65535 characters. Exercise the full database value.
    execution.setErrorMessage(error);
    auditStore().saveExecution(execution);

    var latest = auditStore().findLatestExecution(job.getId()).orElseThrow();
    assertEquals(ExecutionStatus.FAILED, latest.getStatus());
    assertEquals(error, latest.getErrorMessage());
  }

  @Test
  void appendLogs_largeMultibyteMessageWithMdc_isPurgedOnce() {
    var job = persist(newPendingJob());
    var cutoff = Instant.now();
    var log =
        new JobLogEntity(
            job.getId(),
            cutoff.minusSeconds(60),
            JobLogEntity.LogLevel.INFO,
            largeAuditText(),
            Map.of("traceId", "abc-123"));
    auditStore().appendLogs(List.of(log));

    assertEquals(1, auditStore().purgeLogsOlderThan(cutoff));
    assertEquals(0, auditStore().purgeLogsOlderThan(cutoff));
  }

  @Test
  void appendLogs_acceptsLargeMultibyteMessage() {
    var job = persist(newPendingJob());
    var log =
        new JobLogEntity(job.getId(), Instant.now(), JobLogEntity.LogLevel.INFO, largeAuditText());
    assertDoesNotThrow(() -> auditStore().appendLogs(List.of(log)));
  }
}
