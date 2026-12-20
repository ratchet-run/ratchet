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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobStatus;
import run.ratchet.api.exception.KeyNotFoundException;
import run.ratchet.api.exception.KeyProviderUnavailableException;
import run.ratchet.spi.EncryptionKey;
import run.ratchet.spi.KeyProvider;
import run.ratchet.store.converter.EncryptionHolder;
import run.ratchet.store.dto.JobCompletionPlan;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.spi.ExpiredSignalWait;
import run.ratchet.tck.store.AbstractPayloadEncryptionStoreContract.RecordingEngine;
import run.ratchet.tck.store.AbstractPayloadEncryptionStoreContract.SingleKeyProvider;

/**
 * TCK contracts for {@link run.ratchet.store.spi.SignalStore} (composed into {@link
 * run.ratchet.store.spi.JobStore}).
 *
 * <p>Contracts are store-layer only — no RI or CDI involvement. The RI timeout scanner and event
 * publication are tested separately in ratchet unit tests.
 */
public abstract class AbstractSignalStoreContract implements JobStoreContractFixture {

  @BeforeEach
  @AfterEach
  void cleanup() {
    EncryptionHolder.disable();
    cleanupStore();
  }

  @Test
  void createSignalWaitingJob_roundTripsSignalFields() {
    JobEntity job = newWaitingJob("approval", Instant.now().plusSeconds(3600));
    JobEntity saved = persist(job);

    JobEntity reloaded = store().findById(saved.getId()).orElseThrow();

    assertEquals(JobStatus.WAITING, reloaded.getStatus());
    assertEquals("approval", reloaded.getSignalKey());
    assertNotNull(reloaded.getSignalTimeout());
  }

  @Test
  void deliverSignalById_transitionsWaitingToPending() {
    JobEntity job = newWaitingJob("gate-1", Instant.now().plusSeconds(600));
    JobEntity saved = persist(job);
    UUID jobId = saved.getId();

    int count = deliverSignalById(jobId, "{\"approved\":true}", "admin", Instant.now());

    assertEquals(1, count, "exactly one job should be unblocked");
    JobEntity reloaded = store().findById(jobId).orElseThrow();
    assertEquals(JobStatus.PENDING, reloaded.getStatus());
  }

  @Test
  void deliverSignalById_roundTripsPayloadMetadataForExecutionHydration() {
    JobEntity job = newWaitingJob("gate-payload", Instant.now().plusSeconds(600));
    JobEntity saved = persist(job);
    UUID jobId = saved.getId();
    Instant deliveredAt = Instant.now();

    int count = deliverSignalById(jobId, "{\"approved\":true}", "admin", deliveredAt);

    assertEquals(1, count);
    JobEntity reloaded = store().findById(jobId).orElseThrow();
    assertEquals(JobStatus.PENDING, reloaded.getStatus());
    assertEquals("{\"approved\":true}", reloaded.getSignalPayload());
    assertEquals("admin", reloaded.getSignalDeliveredBy());
    assertNotNull(reloaded.getSignalDeliveredAt());
  }

  @Test
  void deliverSignalById_roundTripsDecisionMetadata() {
    JobEntity job = newWaitingJob("gate-decision", Instant.now().plusSeconds(600));
    JobEntity saved = persist(job);
    UUID jobId = saved.getId();
    Instant deliveredAt = Instant.now();

    int count =
        signalStore()
            .deliverSignalById(
                jobId,
                "{\"outcome\":\"REJECTED\"}",
                "DECISION",
                "REJECTED",
                "policy denied",
                "admin",
                deliveredAt,
                "delivery-id-1");

    assertEquals(1, count);
    JobEntity reloaded = store().findById(jobId).orElseThrow();
    assertEquals(JobStatus.PENDING, reloaded.getStatus());
    assertEquals("{\"outcome\":\"REJECTED\"}", reloaded.getSignalPayload());
    assertEquals("DECISION", reloaded.getSignalPayloadType());
    assertEquals("REJECTED", reloaded.getSignalOutcome());
    assertEquals("policy denied", reloaded.getSignalRejectionReason());
    assertEquals("admin", reloaded.getSignalDeliveredBy());
    assertNotNull(reloaded.getSignalDeliveredAt());
    assertEquals("delivery-id-1", reloaded.getSignalDeliveryId());
  }

  @Test
  void deliverSignalById_idempotent_returnZeroOnNonWaiting() {
    JobEntity job = newWaitingJob("gate-2", Instant.now().plusSeconds(600));
    JobEntity saved = persist(job);
    UUID jobId = saved.getId();

    String firstDeliveryId = "first-delivery-id";
    int first =
        signalStore()
            .deliverSignalById(
                jobId,
                "{\"approved\":true}",
                null,
                "APPROVED",
                null,
                "admin",
                Instant.now(),
                firstDeliveryId);
    assertEquals(1, first, "first delivery to a WAITING job must unblock it");

    int second = deliverSignalById(jobId, null, null, Instant.now());

    assertEquals(0, second, "second delivery to a non-WAITING job must return 0");
    JobEntity reloaded = store().findById(jobId).orElseThrow();
    assertEquals(
        JobStatus.PENDING, reloaded.getStatus(), "no-op second delivery must not change status");
    assertEquals(
        "{\"approved\":true}",
        reloaded.getSignalPayload(),
        "no-op second delivery must not overwrite the first payload");
    assertEquals(
        "admin",
        reloaded.getSignalDeliveredBy(),
        "no-op second delivery must not overwrite deliveredBy");
    assertEquals(
        firstDeliveryId,
        reloaded.getSignalDeliveryId(),
        "no-op second delivery must not overwrite the first deliveryId");
  }

  @Test
  void deliverSignalById_missingJob_returnsZero() {
    int count = deliverSignalById(UUID.randomUUID(), null, null, Instant.now());
    assertEquals(0, count);
  }

  @Test
  void deliverSignalByKey_unblocksAllMatchingWaitingJobs() {
    String key = "approval-broadcast";
    JobEntity j1 = persist(newWaitingJob(key, Instant.now().plusSeconds(600)));
    JobEntity j2 = persist(newWaitingJob(key, Instant.now().plusSeconds(600)));
    JobEntity other = persist(newWaitingJob("other-key", Instant.now().plusSeconds(600)));

    int count = deliverSignalByKey(key, "{\"ok\":true}", "system", Instant.now());

    assertEquals(2, count, "both jobs with matching key should be unblocked");

    assertEquals(JobStatus.PENDING, store().findById(j1.getId()).orElseThrow().getStatus());
    assertEquals(JobStatus.PENDING, store().findById(j2.getId()).orElseThrow().getStatus());
    assertEquals(JobStatus.WAITING, store().findById(other.getId()).orElseThrow().getStatus());
  }

  @Test
  void deliverSignalByKey_recordsSharedDeliveryIdAndFindsDeliveredJobs() {
    String key = "approval-broadcast-decision";
    JobEntity j1 = persist(newWaitingJob(key, Instant.now().plusSeconds(600)));
    JobEntity j2 = persist(newWaitingJob(key, Instant.now().plusSeconds(600)));
    persist(newWaitingJob("other-broadcast-decision", Instant.now().plusSeconds(600)));

    int count =
        signalStore()
            .deliverSignalByKey(
                key,
                "{\"approved\":true}",
                "DECISION",
                "APPROVED",
                null,
                "system",
                Instant.now(),
                "delivery-id-2");

    assertEquals(2, count, "both jobs with matching key should be unblocked");

    List<UUID> deliveredIds =
        signalStore().findJobsBySignalDeliveryId("delivery-id-2").stream()
            .map(JobEntity::getId)
            .toList();
    assertTrue(deliveredIds.contains(j1.getId()));
    assertTrue(deliveredIds.contains(j2.getId()));

    JobEntity reloaded = store().findById(j1.getId()).orElseThrow();
    assertEquals("DECISION", reloaded.getSignalPayloadType());
    assertEquals("APPROVED", reloaded.getSignalOutcome());
    assertEquals("delivery-id-2", reloaded.getSignalDeliveryId());
  }

  @Test
  void deliverSignalByKey_noMatch_returnsZero() {
    int count = deliverSignalByKey("no-such-key", null, null, Instant.now());
    assertEquals(0, count);
  }

  @Test
  void signalTimeoutChargesOnlyTheObservedWaitOnce() {
    var waiting = newPendingJob();
    waiting.setStatus(JobStatus.WAITING);
    waiting.setSignalKey("approval");
    var now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
    waiting.setSignalTimeout(now.minusSeconds(10));
    var id = persist(waiting).getId();
    var scanned =
        signalStore().findTimedOutSignalJobs(now, 32, null).stream()
            .filter(j -> id.equals(j.jobId()))
            .findFirst()
            .orElseThrow();
    int version = scanned.version();
    assertFalse(store().retryWaitingAfterSignalTimeout(id, "timeout", now, 1, version));
    assertTrue(store().retryWaitingAfterSignalTimeout(id, "timeout", now, 0, version));
    assertFalse(store().retryWaitingAfterSignalTimeout(id, "timeout", now, 0, version));
    assertEquals(0, signalStore().deliverSignalById(id, null, null, null, null, null, now, null));
    var result = store().findById(id).orElseThrow();
    assertEquals(JobStatus.PENDING, result.getStatus());
    assertEquals(1, result.getAttempts());
    assertEquals(now, result.getScheduledTime());
    assertEquals("timeout", result.getLastError());
  }

  @Test
  void obsoleteSignalTimeoutDoesNotChargeARunningClaimOrANewerWait() {
    var waiting = newPendingJob();
    waiting.setStatus(JobStatus.WAITING);
    waiting.setSignalKey("approval");
    var now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
    waiting.setSignalTimeout(now.minusSeconds(10));
    var id = persist(waiting).getId();
    var scanned =
        signalStore().findTimedOutSignalJobs(now, 32, null).stream()
            .filter(j -> id.equals(j.jobId()))
            .findFirst()
            .orElseThrow();
    int oldVersion = scanned.version();
    var terminal = timeoutPlan(id, oldVersion, store().findById(id).orElseThrow().getAttempts());
    assertEquals(1, signalStore().deliverSignalById(id, null, null, null, null, null, now, null));
    assertTrue(store().tryPickUpJob(id, "current-owner"));
    assertFalse(store().retryWaitingAfterSignalTimeout(id, "stale", now, 0, oldVersion));
    assertFalse(store().commitCompletion(terminal).committed());
    var running = store().findById(id).orElseThrow();
    assertEquals(JobStatus.RUNNING, running.getStatus());
    assertEquals("current-owner", running.getPickedBy());
    assertEquals(0, running.getAttempts());

    assertTrue(store().compareAndSwapStatus(id, JobStatus.RUNNING, JobStatus.WAITING, null));
    assertFalse(store().retryWaitingAfterSignalTimeout(id, "stale", now, 0, oldVersion));
    assertFalse(store().commitCompletion(terminal).committed());
    var nextWait = store().findById(id).orElseThrow();
    assertEquals(JobStatus.WAITING, nextWait.getStatus());
    assertEquals(0, nextWait.getAttempts());
    assertFalse(store().commitCompletion(timeoutPlan(id, nextWait.getVersion(), 1)).committed());
    assertTrue(store().commitCompletion(timeoutPlan(id, nextWait.getVersion(), 0)).committed());
    assertEquals(JobStatus.FAILED, store().findById(id).orElseThrow().getStatus());
  }

  private static JobCompletionPlan timeoutPlan(UUID id, int version, int expectedAttempts) {
    return new JobCompletionPlan(
        id,
        JobStatus.WAITING,
        JobStatus.FAILED,
        null,
        null,
        "signal timeout",
        expectedAttempts + 1,
        null,
        Instant.now(),
        null,
        null,
        null,
        null,
        List.of(),
        null,
        expectedAttempts,
        List.of(),
        UUID.randomUUID(),
        version);
  }

  @Test
  void findTimedOutSignalJobs_returnsAJobThatCannotBeDecrypted() {
    assertScanWithoutKeys(new RemovedKey());
  }

  @Test
  void findTimedOutSignalJobs_doesNotCallTheKeyService() {
    assertScanWithoutKeys(new UnavailableKeys());
  }

  private void assertScanWithoutKeys(KeyProvider keys) {
    Instant now = Instant.now();
    install(new SingleKeyProvider());
    var job = newWaitingJob("encrypted", now.minusSeconds(20));
    job.setEncryptedPayload(true);
    job.setPayload(
        new JobPayload(
            "com.example.Svc", "charge", "(Ljava/lang/String;)V", true, List.of("secret"), null));
    UUID encrypted = persist(job).getId();
    EncryptionHolder.disable();
    UUID readable = persist(newWaitingJob("readable", now.minusSeconds(10))).getId();
    install(keys);

    assertThrows(RuntimeException.class, () -> store().findById(encrypted));
    assertTrue(store().findById(readable).isPresent());
    assertEquals(
        List.of(encrypted, readable),
        signalStore().findTimedOutSignalJobs(now, 2, null).stream()
            .map(ExpiredSignalWait::jobId)
            .toList());
  }

  @Test
  void findTimedOutSignalJobs_goesOnBehindAPosition() {
    Instant now = Instant.now();
    Instant deadline =
        now.minusSeconds(10)
            .truncatedTo(ChronoUnit.SECONDS)
            .plusNanos(123_456_789)
            .truncatedTo(ChronoUnit.MICROS);
    UUID first = persist(newWaitingJob("first", deadline.minusSeconds(1))).getId();
    var expected = new HashSet<UUID>();
    expected.add(first);
    for (int i = 0; i < 5; i++) {
      expected.add(persist(newWaitingJob("tie-" + i, deadline)).getId());
    }

    var seen = new ArrayList<UUID>();
    ExpiredSignalWait after = null;
    for (int i = 0; i < 4; i++) {
      var page = signalStore().findTimedOutSignalJobs(now, 2, after);
      assertEquals(i == 3 ? 0 : 2, page.size());
      if (page.isEmpty()) {
        break;
      }
      page.forEach(wait -> seen.add(wait.jobId()));
      after = page.get(1);
      if (i == 0) {
        assertEquals(1, deliverSignalById(after.jobId(), null, null, now));
      }
    }
    assertEquals(first, seen.get(0));
    assertEquals(6, seen.size());
    assertEquals(expected, new HashSet<>(seen));
  }

  private static void install(KeyProvider keys) {
    EncryptionHolder.install(
        List.of(new RecordingEngine()), RecordingEngine.ALGORITHM_ID, keys, false);
  }

  private static final class RemovedKey implements KeyProvider {
    @Override
    public EncryptionKey currentKey() {
      return new SingleKeyProvider().currentKey();
    }

    @Override
    public EncryptionKey keyById(String keyId) {
      throw new KeyNotFoundException(keyId);
    }
  }

  private static final class UnavailableKeys implements KeyProvider {
    @Override
    public EncryptionKey currentKey() {
      throw new KeyProviderUnavailableException("The key service is down");
    }

    @Override
    public EncryptionKey keyById(String keyId) {
      throw new KeyProviderUnavailableException("The key service is down");
    }
  }

  @Test
  void findTimedOutSignalJobs_returnsJobsPastDeadline() {
    Instant pastDeadline = Instant.now().minusSeconds(10);
    Instant futureDeadline = Instant.now().plusSeconds(3600);

    JobEntity expired = persist(newWaitingJob("expired-key", pastDeadline));
    persist(newWaitingJob("future-key", futureDeadline));

    List<ExpiredSignalWait> timedOut =
        signalStore().findTimedOutSignalJobs(Instant.now(), Integer.MAX_VALUE, null);

    assertTrue(
        timedOut.stream().anyMatch(j -> j.jobId().equals(expired.getId())),
        "expired WAITING job must appear in timeout scan");
    assertFalse(
        timedOut.stream().anyMatch(j -> store().getJobStatus(j.jobId()) != JobStatus.WAITING),
        "only WAITING jobs should be returned");
  }

  @Test
  void findTimedOutSignalJobs_probeDoesNotConsumeWork() {
    Instant cutoff = Instant.now();
    persist(newWaitingJob("probe-future", cutoff.plusSeconds(3600)));
    assertTrue(signalStore().findTimedOutSignalJobs(cutoff, 1, null).isEmpty());

    JobEntity expired = persist(newWaitingJob("probe-expired", cutoff.minusSeconds(30)));
    persist(newWaitingJob("probe-expired-second", cutoff.minusSeconds(20)));
    assertEquals(1, signalStore().findTimedOutSignalJobs(cutoff, 1, null).size());

    List<ExpiredSignalWait> batch = signalStore().findTimedOutSignalJobs(cutoff, 500, null);
    assertEquals(2, batch.size(), "a probe must leave all expired jobs available for the scan");
    assertTrue(batch.stream().anyMatch(job -> job.jobId().equals(expired.getId())));
  }

  @Test
  void findTimedOutSignalJobs_honorsLimit() {
    persist(newWaitingJob("expired-limit-1", Instant.now().minusSeconds(30)));
    persist(newWaitingJob("expired-limit-2", Instant.now().minusSeconds(20)));
    persist(newWaitingJob("expired-limit-3", Instant.now().minusSeconds(10)));

    List<ExpiredSignalWait> timedOut = signalStore().findTimedOutSignalJobs(Instant.now(), 2, null);

    assertEquals(2, timedOut.size(), "timeout scan must honor the requested batch limit");
  }

  @Test
  void findTimedOutSignalJobs_nonPositiveLimit_throws() {
    // Every store rejects a non-positive limit identically (no silent clamp to 1), so callers see
    // the same IllegalArgumentException regardless of backend.
    assertThrows(
        IllegalArgumentException.class,
        () -> signalStore().findTimedOutSignalJobs(Instant.now(), 0, null),
        "limit == 0 must be rejected, not clamped");
    assertThrows(
        IllegalArgumentException.class,
        () -> signalStore().findTimedOutSignalJobs(Instant.now(), -5, null),
        "negative limit must be rejected");
  }

  @Test
  void findTimedOutSignalJobs_excludesFutureDeadlines() {
    Instant futureDeadline = Instant.now().plusSeconds(3600);
    persist(newWaitingJob("future", futureDeadline));

    List<ExpiredSignalWait> timedOut =
        signalStore().findTimedOutSignalJobs(Instant.now(), Integer.MAX_VALUE, null);

    assertFalse(
        timedOut.stream().anyMatch(j -> "future".equals(j.signalKey())),
        "job with future deadline must not appear in timeout scan");
  }

  @Test
  void findTimedOutSignalJobs_excludesDeliveredJobs() {
    Instant pastDeadline = Instant.now().minusSeconds(10);
    JobEntity job = persist(newWaitingJob("delivered", pastDeadline));
    deliverSignalById(job.getId(), null, null, Instant.now());

    List<ExpiredSignalWait> timedOut =
        signalStore().findTimedOutSignalJobs(Instant.now(), Integer.MAX_VALUE, null);

    assertFalse(
        timedOut.stream().anyMatch(j -> j.jobId().equals(job.getId())),
        "already-delivered (PENDING) job must not appear in timeout scan");
  }

  @Test
  void compareAndSwapStatus_waitingToCanceledSucceeds() {
    JobEntity job = persist(newWaitingJob("cancel-waiting", Instant.now().plusSeconds(600)));

    boolean canceled =
        store().compareAndSwapStatus(job.getId(), JobStatus.WAITING, JobStatus.CANCELED, null);

    assertTrue(canceled, "WAITING jobs must be cancellable via CAS");
    assertEquals(JobStatus.CANCELED, store().findById(job.getId()).orElseThrow().getStatus());
  }

  @Test
  void compareAndSwapStatus_waitingToFailedSucceeds() {
    JobEntity job = persist(newWaitingJob("fail-waiting", Instant.now().plusSeconds(600)));
    assertEquals(1, store().incrementRetryAttempt(job.getId(), null, null));

    boolean failed =
        store().compareAndSwapStatus(job.getId(), JobStatus.WAITING, JobStatus.FAILED, "timeout");

    assertTrue(failed, "WAITING jobs must be fail-able via CAS");
    JobEntity reloaded = store().findById(job.getId()).orElseThrow();
    assertEquals(JobStatus.FAILED, reloaded.getStatus());
    assertEquals("timeout", reloaded.getLastError());
    assertEquals(1, reloaded.getAttempts(), "Terminal row must preserve hot-row attempts");
  }

  @Test
  void incrementRetryAttempt_waitingWithExpectedCount() {
    JobEntity job = persist(newWaitingJob("retry-fence", Instant.now().plusSeconds(600)));
    int count = job.getAttempts();
    assertEquals(count + 1, store().incrementRetryAttempt(job.getId(), null, count));
    JobEntity charged = store().findById(job.getId()).orElseThrow();
    assertEquals(-1, store().incrementRetryAttempt(job.getId(), null, count));
    JobEntity after = store().findById(job.getId()).orElseThrow();
    assertEquals(count + 1, after.getAttempts());
    assertEquals(JobStatus.WAITING, after.getStatus());
    assertEquals(charged.getVersion(), after.getVersion());
  }

  private JobEntity newWaitingJob(String signalKey, Instant signalTimeout) {
    JobEntity job = newPendingJob();
    job.setStatus(JobStatus.WAITING);
    job.setSignalKey(signalKey);
    job.setSignalTimeout(signalTimeout);
    return job;
  }

  private int deliverSignalById(
      UUID jobId, String payload, String deliveredBy, Instant deliveredAt) {
    return signalStore()
        .deliverSignalById(
            jobId,
            payload,
            null,
            "APPROVED",
            null,
            deliveredBy,
            deliveredAt,
            UUID.randomUUID().toString());
  }

  private int deliverSignalByKey(
      String signalKey, String payload, String deliveredBy, Instant deliveredAt) {
    return signalStore()
        .deliverSignalByKey(
            signalKey,
            payload,
            null,
            "APPROVED",
            null,
            deliveredBy,
            deliveredAt,
            UUID.randomUUID().toString());
  }

  private static String largeSignalText() {
    return "é".repeat(256 * 1024 / 2);
  }

  @Test
  void deliverSignalById_roundTripsLargeMultibytePayload() {
    var job = persist(newWaitingJob("large-payload", Instant.now().plusSeconds(600)));
    String payload = largeSignalText();
    assertEquals(1, deliverSignalById(job.getId(), payload, "admin", Instant.now()));
    assertEquals(payload, store().findById(job.getId()).orElseThrow().getSignalPayload());
  }

  @Test
  void deliverSignalById_roundTripsLargeMultibyteRejectionReason() {
    var job = persist(newWaitingJob("large-rejection", Instant.now().plusSeconds(600)));
    String reason = largeSignalText();
    assertEquals(
        1,
        signalStore()
            .deliverSignalById(
                job.getId(),
                "{}",
                "DECISION",
                "REJECTED",
                reason,
                "admin",
                Instant.now(),
                "large-rejection-id"));
    assertEquals(reason, store().findById(job.getId()).orElseThrow().getSignalRejectionReason());
  }

  @Test
  void deliverSignalByIdRejectsStaleSave() {
    String key = "stale-id-" + UUID.randomUUID();
    JobEntity waiting = persist(newWaitingJob(key, Instant.now().plusSeconds(3600)));
    JobEntity stale = store().findById(waiting.getId()).orElseThrow();
    assertEquals(
        1, deliverSignalById(waiting.getId(), "{\"approved\":true}", "admin", Instant.now()));
    assertStaleSaveRejected(stale);
    JobEntity after = store().findById(waiting.getId()).orElseThrow();
    assertEquals(JobStatus.PENDING, after.getStatus());
    assertEquals("{\"approved\":true}", after.getSignalPayload());
  }

  @Test
  void deliverSignalByKeyRejectsStaleSave() {
    String key = "stale-key-" + UUID.randomUUID();
    JobEntity waiting = persist(newWaitingJob(key, Instant.now().plusSeconds(3600)));
    JobEntity stale = store().findById(waiting.getId()).orElseThrow();
    assertEquals(1, deliverSignalByKey(key, "{\"approved\":true}", "admin", Instant.now()));
    assertStaleSaveRejected(stale);
    JobEntity after = store().findById(waiting.getId()).orElseThrow();
    assertEquals(JobStatus.PENDING, after.getStatus());
    assertEquals("{\"approved\":true}", after.getSignalPayload());
  }
}
