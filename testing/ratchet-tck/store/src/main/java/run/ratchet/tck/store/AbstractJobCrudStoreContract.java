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
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static run.ratchet.tck.store.AbstractPayloadEncryptionStoreContract.encryptedJob;
import static run.ratchet.tck.store.AbstractPayloadEncryptionStoreContract.installKeys;
import static run.ratchet.tck.store.AbstractPayloadEncryptionStoreContract.persistUnreadable;

import jakarta.persistence.PersistenceException;
import java.sql.SQLTransientConnectionException;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.ConcurrentModificationException;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.JobStatus;
import run.ratchet.api.exception.DuplicateIdempotencyKeyException;
import run.ratchet.api.exception.KeyNotFoundException;
import run.ratchet.api.exception.KeyProviderUnavailableException;
import run.ratchet.api.exception.RatchetOptimisticLockException;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.api.exception.UnsupportedEnvelopeVersionException;
import run.ratchet.spi.ProtectedSurface;
import run.ratchet.store.converter.EncryptionHolder;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobMetadata;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.id.UuidV7Factory;
import run.ratchet.store.spi.ArchiveStore;
import run.ratchet.store.spi.BatchStore;
import run.ratchet.store.spi.EventOutboxStore;
import run.ratchet.store.spi.JobAnalyticsStore;
import run.ratchet.store.spi.JobAuditStore;
import run.ratchet.store.spi.JobCrudStore;
import run.ratchet.store.spi.JobPropertyStore;
import run.ratchet.store.spi.JobQueryStore;
import run.ratchet.store.spi.JobStateStore;
import run.ratchet.store.spi.LockStore;
import run.ratchet.store.spi.PartitionStore;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.store.spi.ResourcePermitStore;
import run.ratchet.store.spi.SignalStore;
import run.ratchet.store.spi.StoredJob;
import run.ratchet.store.spi.TransactionalCompletionStore;
import run.ratchet.store.spi.WorkflowConditionStore;
import run.ratchet.store.util.EncryptionTarget;
import run.ratchet.store.util.PayloadEncryptor;
import run.ratchet.store.util.StoredDataFailure;
import run.ratchet.tck.store.AbstractPayloadEncryptionStoreContract.FailingKeys;
import run.ratchet.tck.store.AbstractPayloadEncryptionStoreContract.RankingKeys;
import run.ratchet.tck.store.AbstractPayloadEncryptionStoreContract.RemovedKey;
import run.ratchet.tck.store.AbstractPayloadEncryptionStoreContract.SingleKeyProvider;
import run.ratchet.tck.util.ConcurrentTestRunner;

/** Base contract tests for {@code JobCrudStore}. */
public abstract class AbstractJobCrudStoreContract implements JobStoreContractFixture {

  @BeforeEach
  @AfterEach
  void cleanupCrudFixture() {
    cleanupStore();
  }

  @Test
  void create_rejectsRecurringMasterWithoutReservingKeys() {
    var rejected = newPendingJob();
    rejected.setId(UuidV7Factory.create());
    rejected.setJobType(JobExecutionType.RECURRING);
    rejected.setCronExpr("0 */10 * * * ?");
    rejected.setZoneId("UTC");
    rejected.setBusinessKey("crud-recurring-master");
    String idempotencyKey = rejected.getIdempotencyKey();

    assertThrows(IllegalArgumentException.class, () -> store().create(rejected));
    assertTrue(store().findById(rejected.getId()).isEmpty());
    assertTrue(store().findBusinessKeyHolder(rejected.getBusinessKey()).isEmpty());
    assertTrue(store().findOriginalJobIdByIdempotencyKey(idempotencyKey).isEmpty());

    var ordinary = newPendingJob();
    ordinary.setJobType(JobExecutionType.SINGLE);
    ordinary.setBusinessKey(rejected.getBusinessKey());
    ordinary.setIdempotencyKey(idempotencyKey);
    var saved = store().create(ordinary);

    assertEquals(
        saved.getId(), store().findBusinessKeyHolder(ordinary.getBusinessKey()).orElseThrow().id());
    assertEquals(
        Optional.of(saved.getId()), store().findOriginalJobIdByIdempotencyKey(idempotencyKey));
    assertEquals(JobStatus.PENDING, store().getJobStatus(saved.getId()));
  }

  @Test
  void saveAndFindById_roundTripsLargeMultibytePayload() {
    String value = "é".repeat(128 * 1024);
    var job = newPendingJob();
    job.setPayload(
        new JobPayload(
            "java.lang.String",
            "valueOf",
            "(Ljava/lang/Object;)Ljava/lang/String;",
            true,
            List.of(value),
            null));
    var saved = store().save(job);
    assertEquals(job.getPayload(), store().findById(saved.getId()).orElseThrow().getPayload());
  }

  @Test
  void save_terminalFailed_roundTripsLargeMultibyteError() {
    String error = "é".repeat(128 * 1024);
    var saved = persist(newPendingJob());
    saved = store().findById(saved.getId()).orElseThrow();
    saved.setStatus(JobStatus.FAILED);
    saved.setLastError(error);
    store().save(saved);
    var found = store().findById(saved.getId()).orElseThrow();
    assertEquals(JobStatus.FAILED, found.getStatus());
    assertEquals(error, found.getLastError());
  }

  @Test
  void saveAndFindById_roundTripsPersistedJob() {
    var saved = persist(newPendingJob());

    var reloaded = store().findById(saved.getId());

    assertTrue(reloaded.isPresent(), "Persisted job should be reloadable by ID");
    assertEquals(saved.getId(), reloaded.get().getId());
  }

  @Test
  void traceContextReadDropsAValueThatIsNull() {
    String traceparent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
    Map<String, String> trace = new LinkedHashMap<>();
    trace.put("traceparent", traceparent);
    trace.put("tracestate", null);
    JobEntity job = newPendingJob();
    job.setTraceContext(trace);
    UUID id = persist(job).getId();

    var stored =
        assertInstanceOf(StoredJob.Decoded.class, store().findStoredJob(id).orElseThrow()).job();
    for (JobEntity read : List.of(store().findById(id).orElseThrow(), stored)) {
      assertEquals(Map.of("traceparent", traceparent), read.getTraceContext());
    }
  }

  @Test
  void save_scheduledTimeAndResourceName_persistsBothChanges() {
    var saved = persist(newPendingJob());
    var job = store().findById(saved.getId()).orElseThrow();
    Instant scheduledTime = job.getScheduledTime().plusSeconds(60);
    job.setScheduledTime(scheduledTime);
    job.setResourceName("updated-resource");

    store().save(job);

    var found = store().findById(job.getId()).orElseThrow();
    assertEquals(scheduledTime, found.getScheduledTime());
    assertEquals("updated-resource", found.getResourceName());
  }

  @Test
  void save_scheduledTimeAndParams_persistsBothChanges() {
    var saved = persist(newPendingJob());
    var job = store().findById(saved.getId()).orElseThrow();
    Instant scheduledTime = job.getScheduledTime().plusSeconds(60);
    Map<String, String> params = Map.of("key", "updated-value");
    job.setScheduledTime(scheduledTime);
    job.setParams(params);

    store().save(job);

    var found = store().findById(job.getId()).orElseThrow();
    assertEquals(scheduledTime, found.getScheduledTime());
    assertEquals(params, found.getParams());
  }

  @Test
  void save_lastErrorAndDependsOnAndCallbacks_persistsEveryChange() {
    var parent = persist(newPendingJob());
    var saved = persist(newPendingJob());
    var job = store().findById(saved.getId()).orElseThrow();
    var onSuccess =
        new JobPayload("com.example.Callback", "onSuccess", "()V", false, List.of(), null);
    var onFailure =
        new JobPayload("com.example.Callback", "onFailure", "()V", false, List.of(), null);
    job.setLastError("updated-error");
    job.setDependsOn(parent.getId());
    job.setOnSuccessPayload(onSuccess);
    job.setOnFailurePayload(onFailure);

    store().save(job);

    var found = store().findById(job.getId()).orElseThrow();
    assertEquals("updated-error", found.getLastError());
    assertEquals(parent.getId(), found.getDependsOn());
    assertEquals(onSuccess, found.getOnSuccessPayload());
    assertEquals(onFailure, found.getOnFailurePayload());
  }

  @Test
  void save_canceledAndSupersededBy_persistsBothChanges() {
    var replacement = persist(newPendingJob());
    var saved = persist(newPendingJob());
    var job = store().findById(saved.getId()).orElseThrow();
    job.setStatus(JobStatus.CANCELED);
    job.setSupersededBy(replacement.getId());

    store().save(job);

    var found = store().findById(job.getId()).orElseThrow();
    assertEquals(JobStatus.CANCELED, found.getStatus());
    assertEquals(replacement.getId(), found.getSupersededBy());
  }

  @Test
  void save_resourceNameOnly_persistsChange() {
    var saved = persist(newPendingJob());
    var job = store().findById(saved.getId()).orElseThrow();
    job.setResourceName("updated-resource");

    store().save(job);

    var found = store().findById(job.getId()).orElseThrow();
    assertEquals("updated-resource", found.getResourceName());
  }

  @Test
  void save_staleScheduledTimeCannotOverwriteConcurrentParams() {
    var saved = persist(newPendingJob());
    var a = store().findById(saved.getId()).orElseThrow();
    var b = store().findById(saved.getId()).orElseThrow();
    Instant originalTime = a.getScheduledTime();
    b.setParams(Map.of("key", "concurrent-value"));
    store().save(b);
    a.setScheduledTime(originalTime.plusSeconds(60));

    assertThrows(RatchetOptimisticLockException.class, () -> store().save(a));

    var found = store().findById(saved.getId()).orElseThrow();
    assertEquals(b.getParams(), found.getParams());
    assertEquals(originalTime, found.getScheduledTime());
  }

  @Test
  void save_staleParamsCannotOverwriteConcurrentResourceName() {
    var saved = persist(newPendingJob());
    var a = store().findById(saved.getId()).orElseThrow();
    var b = store().findById(saved.getId()).orElseThrow();
    var originalParams = a.getParams();
    b.setResourceName("concurrent-resource");
    store().save(b);
    a.setParams(Map.of("key", "stale-write"));

    assertThrows(RatchetOptimisticLockException.class, () -> store().save(a));

    var found = store().findById(saved.getId()).orElseThrow();
    assertEquals("concurrent-resource", found.getResourceName());
    assertEquals(originalParams, found.getParams());
  }

  @Test
  void save_staleTerminalParamsCannotOverwriteConcurrentSupersededBy() {
    var replacement = persist(newPendingJob());
    var saved = persist(newPendingJob());
    var terminal = store().findById(saved.getId()).orElseThrow();
    terminal.setStatus(JobStatus.CANCELED);
    store().save(terminal);
    var a = store().findById(saved.getId()).orElseThrow();
    var b = store().findById(saved.getId()).orElseThrow();
    var originalParams = a.getParams();
    b.setSupersededBy(replacement.getId());
    store().save(b);
    a.setParams(Map.of("key", "stale-write"));

    assertThrows(RatchetOptimisticLockException.class, () -> store().save(a));

    var found = store().findById(saved.getId()).orElseThrow();
    assertEquals(JobStatus.CANCELED, found.getStatus());
    assertEquals(replacement.getId(), found.getSupersededBy());
    assertEquals(originalParams, found.getParams());
  }

  @Test
  void save_sameLoadedInstanceCanBeSavedTwice() {
    var saved = persist(newPendingJob());
    var job = store().findById(saved.getId()).orElseThrow();
    Instant scheduled = job.getScheduledTime().plusSeconds(60);
    job.setScheduledTime(scheduled);
    store().save(job);
    job.setParams(Map.of("key", "second-save"));
    store().save(job);

    var found = store().findById(saved.getId()).orElseThrow();
    assertEquals(scheduled, found.getScheduledTime());
    assertEquals(job.getParams(), found.getParams());
  }

  @Test
  void save_sameCreatedInstanceNeedsNoReload() {
    var job = newPendingJob();
    store().create(job);
    job.setParams(Map.of("key", "after-create"));
    store().save(job);

    assertEquals(job.getParams(), store().findById(job.getId()).orElseThrow().getParams());
  }

  @Test
  void capabilityProbe_agreesWithJavaTypeMembership() {
    // Type membership is the single normative rule for capability advertisement: a store that
    // overrides capability() to report a capability it does not implement, or to hide one it does,
    // desynchronizes the probe from every dependency-injection consumer (the reference engine
    // resolves each capability through CDI Instance<T>). The probe must therefore agree with
    // instanceof, and a present capability must hand back a view of the requested type.
    var store = store();
    List<Class<?>> capabilities =
        List.of(
            RecurringJobStore.class,
            BatchStore.class,
            PartitionStore.class,
            WorkflowConditionStore.class,
            SignalStore.class,
            ResourcePermitStore.class,
            LockStore.class,
            ArchiveStore.class,
            JobQueryStore.class,
            JobAnalyticsStore.class,
            JobAuditStore.class,
            JobPropertyStore.class,
            JobStateStore.class,
            EventOutboxStore.class,
            TransactionalCompletionStore.class);
    for (Class<?> cap : capabilities) {
      var view = store.capability(cap);
      assertEquals(
          cap.isInstance(store),
          view.isPresent(),
          () -> "capability(" + cap.getSimpleName() + ") must agree with Java type membership");
      view.ifPresent(
          v ->
              assertTrue(
                  cap.isInstance(v),
                  () -> "capability(" + cap.getSimpleName() + ") must return a view of that type"));
    }
  }

  @Test
  void saveAndFindById_coercesNullCronAndZoneToStoredDefaults() {
    JobEntity job = newPendingJob();
    job.setCronExpr(null);
    job.setZoneId(null);

    JobEntity saved = persist(job);
    JobEntity reloaded = store().findById(saved.getId()).orElseThrow();

    assertEquals(
        "",
        reloaded.getCronExpr(),
        "null cronExpr must be coerced to an empty string on every store");
    assertEquals("UTC", reloaded.getZoneId(), "null zoneId must be coerced to UTC on every store");
  }

  @Test
  void saveAndFindById_roundTripsCallerPrincipalField() {
    JobEntity job = newPendingJob();
    job.setCallerPrincipal("alice");
    JobEntity saved = persist(job);

    JobEntity reloaded = store().findById(saved.getId()).orElseThrow();

    assertEquals(
        "alice",
        reloaded.getCallerPrincipal(),
        "Caller principal must round-trip through save/findById");
  }

  private record Field(String name, Function<JobMetadata, Object> read) {}

  private static final List<Field> METADATA_FIELDS =
      List.of(
          new Field("getId", JobMetadata::getId),
          new Field("getStatus", JobMetadata::getStatus),
          new Field("getPausedFromStatus", JobMetadata::getPausedFromStatus),
          new Field("getScheduledTime", JobMetadata::getScheduledTime),
          new Field("getJobType", JobMetadata::getJobType),
          new Field("getPublicJobType", JobMetadata::getPublicJobType),
          new Field("getPriority", JobMetadata::getPriority),
          new Field("getAttempts", JobMetadata::getAttempts),
          new Field("getMaxRetries", JobMetadata::getMaxRetries),
          new Field("getBackoffParamMs", JobMetadata::getBackoffParamMs),
          new Field("getTimeoutSec", JobMetadata::getTimeoutSec),
          new Field("getCronExpr", JobMetadata::getCronExpr),
          new Field("getZoneId", JobMetadata::getZoneId),
          new Field("getNextFire", JobMetadata::getNextFire),
          new Field("isEncryptedPayload", JobMetadata::isEncryptedPayload),
          new Field("getEncryptionKeyId", JobMetadata::getEncryptionKeyId),
          new Field("getTargetClass", JobMetadata::getTargetClass),
          new Field("getMethodName", JobMetadata::getMethodName),
          new Field("getIdempotencyKey", JobMetadata::getIdempotencyKey),
          new Field("getBusinessKey", JobMetadata::getBusinessKey),
          new Field("getResourceName", JobMetadata::getResourceName),
          new Field("getExecutionTarget", JobMetadata::getExecutionTarget),
          new Field("getDependsOn", JobMetadata::getDependsOn),
          new Field("getRecurringMasterId", JobMetadata::getRecurringMasterId),
          new Field("getSupersededBy", JobMetadata::getSupersededBy),
          new Field("getPickedBy", JobMetadata::getPickedBy),
          new Field("getPickedAt", JobMetadata::getPickedAt),
          new Field("getLastError", JobMetadata::getLastError),
          new Field("getCreatedAt", JobMetadata::getCreatedAt),
          new Field("getCallerPrincipal", JobMetadata::getCallerPrincipal),
          new Field("getUpdatedAt", JobMetadata::getUpdatedAt),
          new Field("getExecutionStartTime", JobMetadata::getExecutionStartTime),
          new Field("getExecutionEndTime", JobMetadata::getExecutionEndTime),
          new Field("getExecutionDurationMs", JobMetadata::getExecutionDurationMs),
          new Field("getQueueWaitMs", JobMetadata::getQueueWaitMs),
          new Field("getResultType", JobMetadata::getResultType),
          new Field("getRowVersion", JobMetadata::getRowVersion),
          new Field("getVersion", JobMetadata::getVersion),
          new Field("getClaimSeq", JobMetadata::getClaimSeq),
          new Field("getSignalKey", JobMetadata::getSignalKey),
          new Field("getSignalTimeout", JobMetadata::getSignalTimeout),
          new Field("getSignalPayloadType", JobMetadata::getSignalPayloadType),
          new Field("getSignalOutcome", JobMetadata::getSignalOutcome),
          new Field("getSignalRejectionReason", JobMetadata::getSignalRejectionReason),
          new Field("getSignalDeliveredAt", JobMetadata::getSignalDeliveredAt),
          new Field("getSignalDeliveredBy", JobMetadata::getSignalDeliveredBy),
          new Field("getSignalDeliveryId", JobMetadata::getSignalDeliveryId),
          new Field("getTargetMissingSince", JobMetadata::getTargetMissingSince),
          new Field("getTerminalStatus", JobMetadata::getTerminalStatus));

  private void assertMetadata(UUID id, JobStatus status) {
    JobEntity full = store().findById(id).orElseThrow();
    JobMetadata metadata = store().findMetadataById(id).orElseThrow();
    assertEquals(status, full.getStatus());
    assertMetadata(full, metadata);
  }

  private static void assertMetadata(JobEntity full, JobMetadata metadata) {
    assertFalse(metadata instanceof JobEntity);
    for (Field field : METADATA_FIELDS) {
      assertEquals(field.read().apply(full), field.read().apply(metadata), field.name());
    }
  }

  @Test
  void metadataMatchesWaitingJobWithoutReadingPayloads() {
    JobEntity job = newPendingJob("metadata");
    job.setStatus(JobStatus.WAITING);
    job.setSignalKey("approval");
    job.setSignalTimeout(Instant.now().plusSeconds(600));
    job.setSignalPayload("signal");
    job.setSignalPayloadType("RAW");
    job.setParams(Map.of("key", "value"));
    job.setTraceContext(Map.of("trace", "value"));
    job.setBackoffPolicy(BackoffPolicy.FIXED);
    job.setBackoffParamMs(500);
    JobPayload payload = new JobPayload("example.Service", "call", "()V", false, List.of(), null);
    job.setPayload(payload);
    job.setOnSuccessPayload(payload);
    job.setOnFailurePayload(payload);
    UUID id = persist(job).getId();
    JobEntity full = store().findById(id).orElseThrow();
    assertNotNull(full.getPayload());
    assertNotNull(full.getParams());
    assertNotNull(full.getOnSuccessPayload());
    assertNotNull(full.getOnFailurePayload());
    assertEquals("signal", full.getSignalPayload());
    assertNotNull(full.getTraceContext());
    assertEquals(List.of("metadata"), full.getTags());
    assertEquals(BackoffPolicy.FIXED, full.getBackoffPolicy());
    assertMetadata(id, JobStatus.WAITING);
  }

  @Test
  void metadataOmitsStoredResultButKeepsItsType() {
    UUID id = persist(newPendingJob()).getId();
    assertTrue(store().tryPickUpJob(id, "worker"));
    Instant now = store().getDatabaseTime();
    assertTrue(store().markJobSucceeded(id, "\"ok\"", String.class.getName(), now, now, 0L, 0L));
    assertNotNull(store().findById(id).orElseThrow().getJobResult());
    assertMetadata(id, JobStatus.SUCCEEDED);
  }

  @Test
  void metadataMatchesClaimAndTerminalFailure() {
    JobEntity job = newPendingJob();
    job.setDependsOn(persist(newPendingJob()).getId());
    UUID id = persist(job).getId();
    assertTrue(store().tryPickUpJob(id, "worker"));
    assertMetadata(id, JobStatus.RUNNING);
    long seq = store().findMetadataById(id).orElseThrow().getClaimSeq();
    assertTrue(store().markJobFailedTerminal(id, "failed", 1, seq));
    assertMetadata(id, JobStatus.FAILED);
  }

  @Test
  void metadataIsEmptyForUnknownId() {
    assertTrue(store().findMetadataById(UUID.randomUUID()).isEmpty());
  }

  @Test
  void metadataSurvivesKeyRemovalAndFailure() {
    try {
      UUID id = persistUnreadable(this);
      JobMetadata live = store().findMetadataById(id).orElseThrow();
      assertEquals(JobStatus.PENDING, live.getStatus());
      assertTrue(live.isEncryptedPayload());
      assertTrue(store().tryPickUpJob(id, "worker"));
      long seq = store().findMetadataById(id).orElseThrow().getClaimSeq();
      assertTrue(store().markJobFailedTerminal(id, "failed", 1, seq));
      assertThrows(RuntimeException.class, () -> store().findById(id));
      assertEquals(JobStatus.FAILED, store().findMetadataById(id).orElseThrow().getStatus());
    } finally {
      EncryptionHolder.disable();
    }
  }

  @Test
  void metadataByIdsIncludesUnreadableJobsOnce() {
    try {
      JobEntity first = persist(newPendingJob());
      JobEntity second = persist(newPendingJob());
      UUID unreadable = persistUnreadable(this);
      var jobs =
          store()
              .findMetadataByIds(
                  List.of(
                      first.getId(), unreadable, second.getId(), UUID.randomUUID(), unreadable));
      assertEquals(3, jobs.size());
      assertEquals(
          Set.of(first.getId(), second.getId(), unreadable),
          new HashSet<>(jobs.stream().map(JobMetadata::getId).toList()));
      for (JobMetadata job : jobs) {
        if (job.getId().equals(unreadable)) {
          assertFalse(job instanceof JobEntity);
          assertTrue(job.isEncryptedPayload());
          assertEquals(JobStatus.PENDING, job.getStatus());
        } else {
          assertMetadata(store().findById(job.getId()).orElseThrow(), job);
        }
      }
      assertTrue(store().findMetadataByIds(List.of()).isEmpty());
    } finally {
      EncryptionHolder.disable();
    }
  }

  @Test
  void dependantMetadataPreservesPagesAcrossKeyRemoval() {
    try {
      UUID parent = persist(newPendingJob()).getId();
      installKeys(new SingleKeyProvider());
      List<UUID> encrypted = new ArrayList<>();
      for (int i = 0; i < 5; i++) {
        boolean protect = i == 1 || i == 3;
        JobEntity child = protect ? encryptedJob(this) : newPendingJob();
        child.setEncryptedPayload(protect);
        child.setDependsOn(parent);
        child.setStatus(JobStatus.WAITING);
        UUID id = persist(child).getId();
        if (protect) encrypted.add(id);
      }
      var expected = store().findDependants(parent, 10, 0);
      assertEquals(5, expected.size());
      assertEquals(
          expected.stream().map(JobEntity::getId).toList(),
          store().findDependantMetadata(parent, 10, 0).stream().map(JobMetadata::getId).toList());
      installKeys(new RemovedKey());
      for (UUID id : encrypted) {
        assertInstanceOf(StoredJob.Undecodable.class, store().findStoredJob(id).orElseThrow());
      }
      var all = store().findDependantMetadata(parent, 10, 0);
      assertEquals(5, all.size());
      for (int i = 0; i < 5; i++) {
        assertMetadata(expected.get(i), all.get(i));
        if (i > 0) assertFalse(all.get(i).getCreatedAt().isBefore(all.get(i - 1).getCreatedAt()));
      }
      List<JobMetadata> pages = new ArrayList<>();
      for (int offset : List.of(0, 2, 4)) {
        var page = store().findDependantMetadata(parent, 2, offset);
        assertEquals(Math.min(2, 5 - offset), page.size());
        pages.addAll(page);
      }
      assertEquals(all, pages);
      assertTrue(store().findDependantMetadata(UUID.randomUUID(), 2, 0).isEmpty());
    } finally {
      EncryptionHolder.disable();
    }
  }

  @Test
  void dependantReadsShareOneOrderWhenIdsRunAgainstCreationTime() throws InterruptedException {
    UUID parent = persist(newPendingJob()).getId();
    long high = UUID.randomUUID().getMostSignificantBits();
    // The first child is older whether the store keeps the supplied time or uses its own clock.
    UUID earlier = createDependant(parent, new UUID(high, 2L), "2010-01-01T00:00:00Z");
    Thread.sleep(5);
    UUID later = createDependant(parent, new UUID(high, 1L), "2020-01-01T00:00:00Z");
    assertTrue(
        store()
            .findMetadataById(earlier)
            .orElseThrow()
            .getCreatedAt()
            .isBefore(store().findMetadataById(later).orElseThrow().getCreatedAt()));
    List<UUID> order = List.of(earlier, later);
    assertEquals(
        order, store().findDependants(parent, 10, 0).stream().map(JobEntity::getId).toList());
    assertEquals(
        order,
        store().findDependantMetadata(parent, 10, 0).stream().map(JobMetadata::getId).toList());
    assertEquals(earlier, store().findDependants(parent, 1, 0).get(0).getId());
    assertEquals(earlier, store().findDependantMetadata(parent, 1, 0).get(0).getId());
  }

  private UUID createDependant(UUID parent, UUID id, String createdAt) {
    JobEntity child = newPendingJob();
    child.setId(id);
    child.setCreatedAt(Instant.parse(createdAt));
    child.setDependsOn(parent);
    child.setStatus(JobStatus.WAITING);
    return store().create(child).getId();
  }

  @Test
  void storedJobReturnsTagsAndDecodeFailure() {
    try {
      JobEntity plain = newPendingJob("plain");
      plain.setPayload(
          new JobPayload(
              "example.Step",
              "accept",
              "(Ljava/lang/String;)V",
              true,
              Collections.singletonList(null),
              List.of(0)));
      UUID readable = persist(plain).getId();
      JobEntity strict = store().findById(readable).orElseThrow();
      var decoded =
          assertInstanceOf(StoredJob.Decoded.class, store().findStoredJob(readable).orElseThrow());
      assertSame(decoded.job(), decoded.metadata());
      assertEquals(readable, decoded.job().getId());
      assertEquals(strict.getPayload(), decoded.job().getPayload());
      assertEquals(List.of(0), decoded.job().getPayload().runtimeArgIndexes());
      assertMetadata(strict, JobMetadata.copyOf(decoded.job()));
      assertEquals(List.of("plain"), decoded.tags());
      assertTrue(store().findStoredJob(UUID.randomUUID()).isEmpty());
      UUID id = persistUnreadable(this, "protected");
      var result =
          assertInstanceOf(StoredJob.Undecodable.class, store().findStoredJob(id).orElseThrow());
      assertEquals(store().findMetadataById(id).orElseThrow(), result.metadata());
      assertEquals(List.of("protected"), result.tags());
      assertEquals(StoredDataFailure.UNREADABLE, StoredDataFailure.classify(result.cause()));
    } finally {
      EncryptionHolder.disable();
    }
  }

  @Test
  void storedJobDistinguishesOutageFromNewerEnvelope() {
    try {
      UUID id = persistUnreadable(this);
      installKeys(new FailingKeys(new KeyProviderUnavailableException("offline")));
      var failure = assertThrows(RuntimeException.class, () -> store().findStoredJob(id));
      assertEquals(StoredDataFailure.OUTAGE, StoredDataFailure.classify(failure));
      installKeys(new FailingKeys(new UnsupportedEnvelopeVersionException(2, 1)));
      var result =
          assertInstanceOf(StoredJob.Undecodable.class, store().findStoredJob(id).orElseThrow());
      assertEquals(StoredDataFailure.NEWER_ENVELOPE, StoredDataFailure.classify(result.cause()));
    } finally {
      EncryptionHolder.disable();
    }
  }

  /** The value read first must not decide a strict read when another value fails more severely. */
  @Test
  void findByIdAndFindStoredJobRankEveryProtectedValue() {
    try {
      var keys = new RankingKeys();
      installKeys(keys);
      JobEntity job = encryptedJob(this);
      job.setOnSuccessPayload(
          new JobPayload(
              "example.Task", "done", "(Ljava/lang/String;)V", true, List.of("a"), null));
      job.setOnFailurePayload(
          new JobPayload(
              "example.Task", "fail", "(Ljava/lang/String;)V", true, List.of("b"), null));
      job.setParams(Map.of("first", "one", "second", "two"));
      UUID id = persist(job).getId();

      // The write also requests a key for encryption_key_id. Only the read identifies the five
      // keys that protect the payload, both callbacks and both parameters.
      keys.requested.clear();
      store().findById(id).orElseThrow();
      Set<String> protectedKeys = Set.copyOf(keys.requested);
      assertEquals(5, protectedKeys.size());

      Function<String, RuntimeException> outage = KeyProviderUnavailableException::new;
      Function<String, RuntimeException> removed = KeyNotFoundException::new;
      Function<String, RuntimeException> newer =
          key -> new UnsupportedEnvelopeVersionException(2, 1);
      for (String key : protectedKeys) {
        keys.fail(key, outage, removed);
        assertRankedReads(id, StoredDataFailure.UNREADABLE, "outage on " + key + ", others gone");
        keys.fail(key, newer, removed);
        assertRankedReads(id, StoredDataFailure.UNREADABLE, "newer on " + key + ", others gone");
        keys.fail(key, removed, outage);
        assertRankedReads(id, StoredDataFailure.UNREADABLE, "removed " + key + ", others offline");
        keys.fail(key, newer, outage);
        assertRankedReads(id, StoredDataFailure.OUTAGE, "newer on " + key + ", others offline");
      }
    } finally {
      EncryptionHolder.disable();
    }
  }

  private void assertRankedReads(UUID id, StoredDataFailure expected, String message) {
    var strict = assertThrows(RuntimeException.class, () -> store().findById(id), message);
    assertEquals(expected, StoredDataFailure.classify(strict), message);
    if (expected == StoredDataFailure.OUTAGE) {
      var thrown = assertThrows(RuntimeException.class, () -> store().findStoredJob(id), message);
      assertEquals(expected, StoredDataFailure.classify(thrown), message);
    } else {
      var stored =
          assertInstanceOf(
              StoredJob.Undecodable.class, store().findStoredJob(id).orElseThrow(), message);
      assertEquals(expected, StoredDataFailure.classify(stored.cause()), message);
    }
  }

  @Test
  void fullListsAndLegacyClaimStillRequireDecoding() {
    try {
      UUID parent = persist(newPendingJob()).getId();
      installKeys(new SingleKeyProvider());
      JobEntity plain = newPendingJob();
      plain.setEncryptedPayload(false);
      JobEntity encrypted = encryptedJob(this);
      for (JobEntity child : List.of(plain, encrypted)) {
        child.setDependsOn(parent);
        persist(child);
      }
      installKeys(new RemovedKey());
      for (var read :
          List.<Executable>of(
              () -> store().findByIds(List.of(plain.getId(), encrypted.getId())),
              () -> store().findDependants(parent, 2, 0),
              () -> store().claimNextBatch(10, "strict-worker"))) {
        var failure = assertThrows(RuntimeException.class, read);
        assertEquals(StoredDataFailure.UNREADABLE, StoredDataFailure.classify(failure));
      }
    } finally {
      EncryptionHolder.disable();
    }
  }

  @Test
  void archivingMovesAnUnreadableJobAsStored() {
    try {
      installKeys(new SingleKeyProvider());
      UUID id = persist(encryptedJob(this)).getId();
      var resultTarget = EncryptionTarget.rowBound(ProtectedSurface.RESULT, id);
      store().compareAndSwapStatus(id, JobStatus.PENDING, JobStatus.RUNNING, null);
      store()
          .markJobSucceeded(
              id,
              PayloadEncryptor.encryptJsonColumn("42", true, resultTarget),
              "java.lang.Long",
              Instant.EPOCH,
              Instant.EPOCH.plusSeconds(1),
              1000L,
              0L);
      installKeys(new RemovedKey());
      assertInstanceOf(StoredJob.Undecodable.class, store().findStoredJob(id).orElseThrow());
      var archive = archiveStore();
      assertEquals(1, archive.archiveAndDeleteJobsBatch(List.of(id), "tck", "tck"));
      assertTrue(store().findMetadataById(id).isEmpty());
      var archived = archive.findArchivedJob(id).orElseThrow();
      assertEquals(JobStatus.SUCCEEDED, archived.getFinalStatus());
      assertEquals("com.example.Svc", archived.getTargetClass());
      assertEquals("charge", archived.getMethodName());
      assertEquals("java.lang.Long", archived.getResultType());
      // The archive keeps the result as it was stored, still encrypted.
      var failure =
          assertThrows(
              RuntimeException.class,
              () -> PayloadEncryptor.decryptJsonColumn(archived.getJobResult(), resultTarget));
      assertEquals(StoredDataFailure.UNREADABLE, StoredDataFailure.classify(failure));
      installKeys(new SingleKeyProvider());
      assertEquals("42", PayloadEncryptor.decryptJsonColumn(archived.getJobResult(), resultTarget));
    } finally {
      EncryptionHolder.disable();
    }
  }

  @Test
  void findByIdLatest_roundTripsPersistedJob() {
    var saved = persist(newPendingJob());

    var reloaded = store().findByIdLatest(saved.getId());

    assertTrue(reloaded.isPresent(), "Persisted job should be reloadable by latest read");
    assertEquals(saved.getId(), reloaded.get().getId());
  }

  @Test
  void findByIds_returnsEveryRequestedRow() {
    var first = persist(newPendingJob());
    var second = persist(newPendingJob());

    var jobs = store().findByIds(List.of(first.getId(), second.getId()));

    assertEquals(2, jobs.size(), "findByIds should return both persisted jobs");
  }

  @Test
  void findByIdempotencyKey_returnsMatchingJob() {
    var saved = persist(newPendingJob());

    var reloaded = store().findByIdempotencyKey(saved.getIdempotencyKey());

    assertTrue(reloaded.isPresent(), "Persisted job should be reloadable by idempotency key");
    assertEquals(saved.getId(), reloaded.get().getId());
  }

  @Test
  void idempotencyKeySurvivesDeletionAndRejectsReuse() {
    var saved = persist(newPendingJob());
    store().delete(saved.getId());
    assertEquals(
        Optional.of(saved.getId()),
        store().findOriginalJobIdByIdempotencyKey(saved.getIdempotencyKey()));
    var duplicate = newPendingJob();
    duplicate.setIdempotencyKey(saved.getIdempotencyKey());
    assertThrows(DuplicateIdempotencyKeyException.class, () -> store().create(duplicate));
    assertEquals(
        Optional.of(saved.getId()),
        store().findOriginalJobIdByIdempotencyKey(saved.getIdempotencyKey()));
  }

  @Test
  void idempotencyKeySurvivesArchiveAndPurge() {
    var saved = persist(newPendingJob());
    store().compareAndSwapStatus(saved.getId(), JobStatus.PENDING, JobStatus.RUNNING, null);
    store()
        .markJobSucceeded(
            saved.getId(), null, null, Instant.EPOCH, Instant.EPOCH.plusSeconds(1), 1000L, 0L);
    var archive = archiveStore();
    archive.archiveAndDeleteJobsBatch(List.of(saved.getId()), "tck", "tck");
    archive.purgeArchivedJobs(Instant.now().plusSeconds(60));
    assertFalse(store().findById(saved.getId()).isPresent());
    assertEquals(
        Optional.of(saved.getId()),
        store().findOriginalJobIdByIdempotencyKey(saved.getIdempotencyKey()));
    var duplicate = newPendingJob();
    duplicate.setIdempotencyKey(saved.getIdempotencyKey());
    assertThrows(DuplicateIdempotencyKeyException.class, () -> store().create(duplicate));
  }

  /** Returns the representative stale-write exception used to probe this fixture. */
  protected RuntimeException staleWriteProbeException() {
    return new ConcurrentModificationException("probe");
  }

  @Test
  void save_concurrentMutation_oneThreadObservesStaleWrite() {
    // Skip cleanly if this fixture does not surface optimistic-lock failures (e.g., MongoDB
    // standalone without replica-set transactions). Without this gate the test fails with a
    // misleading "exactly one thread must observe a stale-write failure" message that looks
    // like a real concurrency bug rather than a missing fixture override.
    Assumptions.assumeTrue(
        isStaleWriteException(staleWriteProbeException()),
        "Fixture does not surface optimistic-lock failures; skipping stale-write contract.");

    JobEntity initial = persist(newPendingJob());
    UUID id = initial.getId();

    // Pre-load both snapshots BEFORE the latch release. Both hold the same version.
    JobEntity snapshotA = store().findById(id).orElseThrow();
    JobEntity snapshotB = store().findById(id).orElseThrow();

    List<Throwable> failures =
        ConcurrentTestRunner.runAll(
            Duration.ofSeconds(10),
            () -> {
              snapshotA.setStatus(JobStatus.RUNNING);
              store().save(snapshotA);
            },
            () -> {
              snapshotB.setStatus(JobStatus.CANCELED);
              store().save(snapshotB);
            });

    long staleWriteCount =
        failures.stream().filter(t -> t != null && isStaleWriteException(t)).count();
    long otherFailureCount =
        failures.stream().filter(t -> t != null && !isStaleWriteException(t)).count();

    assertEquals(
        0L,
        otherFailureCount,
        "no thread should fail with a non-stale-write exception; got " + failures);
    assertEquals(
        1L,
        staleWriteCount,
        "exactly one thread must observe a stale-write failure; got " + failures);
  }

  @Test
  void save_staleLiveSnapshotAfterTerminalization_reportsStaleWrite() {
    JobEntity initial = persist(newPendingJob());
    UUID id = initial.getId();

    JobEntity staleLiveSnapshot = store().findById(id).orElseThrow();
    JobEntity terminalizingSnapshot = store().findById(id).orElseThrow();

    terminalizingSnapshot.setStatus(JobStatus.CANCELED);
    store().save(terminalizingSnapshot);

    staleLiveSnapshot.setStatus(JobStatus.RUNNING);
    RuntimeException failure =
        assertThrows(RuntimeException.class, () -> store().save(staleLiveSnapshot));

    assertTrue(
        isStaleWriteException(failure),
        "a pre-terminal live snapshot must fail as a stale write after terminalization; got "
            + failure);
  }

  @Test
  void findById_unknownId_returnsEmpty() {
    var result = store().findById(new UUID(0L, Long.MAX_VALUE));

    assertTrue(result.isEmpty(), "findById with unknown ID should return empty");
  }

  @Test
  void delete_removesJob() {
    var saved = persist(newPendingJob());
    UUID id = saved.getId();

    store().delete(id);

    assertTrue(store().findById(id).isEmpty(), "Deleted job should not be found");
  }

  @Test
  void findBusinessKeyHolder_returnsMatchingJob() {
    var job = newPendingJob();
    job.setBusinessKey("bk-test-" + job.getIdempotencyKey());
    var saved = persist(job);

    var result = store().findBusinessKeyHolder(saved.getBusinessKey());

    assertTrue(result.isPresent(), "findBusinessKeyHolder should return the matching job");
    assertEquals(saved.getId(), result.get().id());
  }

  @Test
  void findBusinessKeyHolder_ignoresTerminalJobs() {
    var job = newPendingJob();
    job.setBusinessKey("bk-terminal-" + job.getIdempotencyKey());
    var saved = persist(job);
    store().compareAndSwapStatus(saved.getId(), JobStatus.PENDING, JobStatus.RUNNING, null);
    store().markJobSucceeded(saved.getId(), null, null, Instant.now(), Instant.now(), 0L, 0L);

    // Guard: verify the CAS actually landed before testing the query filter
    var reloaded = store().findById(saved.getId()).orElseThrow();
    assertEquals(JobStatus.SUCCEEDED, reloaded.getStatus(), "Job should be SUCCEEDED");

    var result = store().findBusinessKeyHolder(saved.getBusinessKey());

    assertFalse(
        result.isPresent(), "findBusinessKeyHolder should not return terminal (SUCCEEDED) jobs");
  }

  @Test
  void findDependants_returnsDependentJobs() {
    var parent = persist(newPendingJob());

    var child1 = newPendingJob();
    child1.setDependsOn(parent.getId());
    persist(child1);

    var child2 = newPendingJob();
    child2.setDependsOn(parent.getId());
    persist(child2);

    var dependants = store().findDependants(parent.getId(), JobCrudStore.DEFAULT_PAGE_LIMIT, 0);

    assertEquals(2, dependants.size(), "findDependants should return both dependent jobs");
  }

  @Test
  void findDependants_returnsRequestedPage() {
    var parent = persist(newPendingJob());

    var child1 = newPendingJob();
    child1.setDependsOn(parent.getId());
    var saved1 = persist(child1);

    var child2 = newPendingJob();
    child2.setDependsOn(parent.getId());
    var saved2 = persist(child2);

    var page0 = store().findDependants(parent.getId(), 1, 0);
    var page1 = store().findDependants(parent.getId(), 1, 1);

    assertEquals(1, page0.size(), "first dependant page should honor limit");
    assertEquals(1, page1.size(), "second dependant page should honor offset");
    assertTrue(
        List.of(saved1.getId(), saved2.getId()).contains(page0.get(0).getId()),
        "first page should contain one saved child");
    assertTrue(
        List.of(saved1.getId(), saved2.getId()).contains(page1.get(0).getId()),
        "second page should contain one saved child");
  }

  @Test
  void countPendingJobs_returnsAccurateCount() {
    persist(newPendingJob());
    persist(newPendingJob());
    persist(newPendingJob());

    var running = persist(newPendingJob());
    store().compareAndSwapStatus(running.getId(), JobStatus.PENDING, JobStatus.RUNNING, null);

    long count = store().countPendingJobs();

    assertEquals(3L, count, "countPendingJobs should count only PENDING jobs");
  }

  @Test
  void create_returnsThePersistedCreationTime() {
    var supplied = newPendingJob();
    supplied.setCreatedAt(Instant.parse("2011-02-03T04:05:06.123456789Z"));
    var generated = newPendingJob();
    generated.setCreatedAt(null);
    for (var job : List.of(supplied, generated)) {
      var created = store().create(job);
      var persisted = store().findById(created.getId()).orElseThrow();
      assertNotNull(created.getCreatedAt());
      assertEquals(persisted.getCreatedAt(), created.getCreatedAt());
    }
  }

  protected final void assertCreateRollsBackOnTransientTimestampReadFailure(
      JpaContainerFixture fixture) {
    var job = newPendingJob();
    job.setCreatedAt(Instant.parse("2011-02-03T04:05:06.123456789Z"));
    job.setBusinessKey("crud-timestamp-read-failure");
    var failure =
        new PersistenceException(
            new SQLTransientConnectionException("Injected timestamp read failure"));
    var inserted = new AtomicBoolean();
    fixture.observeNativeQueries(
        (sql, event) -> {
          if (event.completed()
              && event.operation().equals("executeUpdate")
              && sql.startsWith("INSERT INTO scheduler_job (")) {
            assertEquals(1, event.result());
            inserted.set(true);
          }
          if (!event.completed()
              && event.operation().equals("getSingleResult")
              && sql.equals("SELECT created_at FROM scheduler_job WHERE job_id = ?")) {
            assertTrue(inserted.get(), "The cold row must be inserted before the timestamp read");
            throw failure;
          }
        });
    try {
      var translated =
          assertThrows(
              RatchetTransientStoreException.class,
              () -> fixture.runInTransaction(() -> store().create(job)));
      assertSame(failure, translated.getCause());
    } finally {
      fixture.observeNativeQueries((sql, event) -> {});
    }

    assertTrue(store().findById(job.getId()).isEmpty());
    assertTrue(store().findBusinessKeyHolder(job.getBusinessKey()).isEmpty());
    assertTrue(store().findOriginalJobIdByIdempotencyKey(job.getIdempotencyKey()).isEmpty());
    var retried = store().create(job);
    assertEquals(
        store().findById(retried.getId()).orElseThrow().getCreatedAt(), retried.getCreatedAt());
  }

  @Test
  void create_setsCreatedAt() {
    JobEntity job = newPendingJob();

    JobEntity created = store().create(job);

    assertNotNull(created.getCreatedAt(), "create() must populate createdAt");
  }

  @Test
  void create_duplicateId_throws() {
    JobEntity job = newPendingJob();
    store().create(job);

    assertThrows(
        RuntimeException.class,
        () -> store().create(job),
        "create() must reject a duplicate ID (insert-only semantics)");
  }

  @Test
  void save_preservesCreatedAt() {
    JobEntity job = newPendingJob();
    JobEntity created = store().create(job);
    Instant originalCreatedAt = created.getCreatedAt();
    assertNotNull(originalCreatedAt, "create() must set createdAt before the save round-trip");

    created.setStatus(JobStatus.RUNNING);
    JobEntity updated = store().save(created);

    assertEquals(
        originalCreatedAt,
        updated.getCreatedAt(),
        "save() must not overwrite the createdAt set by create()");
  }

  @Test
  void findStatusesByIds_returnsMixedStatuses() {
    // Status reads include live and terminal jobs, including both cancel paths.
    var succeeded = persist(newPendingJob());
    assertEquals(succeeded.getId(), store().claimNextBatch(1, "status-node").get(0).getId());
    assertTrue(
        store().markJobSucceededMinimal(succeeded.getId(), Instant.now(), Instant.now(), 0L, 0L));
    var failed = persist(newPendingJob());
    var failedClaim = store().claimNextBatch(1, "status-node").get(0);
    assertEquals(failed.getId(), failedClaim.getId());
    assertTrue(
        store().markJobFailedTerminal(failed.getId(), "failed", 1, failedClaim.getClaimSeq()));
    var canceledRunning = persist(newPendingJob());
    assertEquals(canceledRunning.getId(), store().claimNextBatch(1, "status-node").get(0).getId());
    assertTrue(store().cancelRunningJob(canceledRunning.getId(), null));
    var running = persist(newPendingJob());
    assertEquals(running.getId(), store().claimNextBatch(1, "status-node").get(0).getId());
    var paused = persist(newPendingJob());
    assertTrue(store().transitionToPaused(paused.getId(), JobStatus.PENDING));
    var canceledPending = persist(newPendingJob());
    assertTrue(store().cancelJob(canceledPending.getId()));
    var pending = persist(newPendingJob());
    Map<UUID, JobStatus> expected =
        Map.of(
            pending.getId(), JobStatus.PENDING,
            running.getId(), JobStatus.RUNNING,
            paused.getId(), JobStatus.PAUSED,
            succeeded.getId(), JobStatus.SUCCEEDED,
            failed.getId(), JobStatus.FAILED,
            canceledPending.getId(), JobStatus.CANCELED,
            canceledRunning.getId(), JobStatus.CANCELED);
    assertEquals(expected, store().findStatusesByIds(expected.keySet()));
  }

  @Test
  void findStatusesByIds_missingIdsAreAbsent() {
    // Unknown ids are absent rather than assigned a synthetic status.
    var job = persist(newPendingJob());
    assertEquals(
        Map.of(job.getId(), JobStatus.PENDING),
        store().findStatusesByIds(List.of(job.getId(), UUID.randomUUID(), UUID.randomUUID())));
  }

  @Test
  void findStatusesByIds_emptyInput_returnsEmpty() {
    // An empty status read returns an empty map, on any fixture.
    assertTrue(store().findStatusesByIds(List.of()).isEmpty());
  }

  @Test
  void findStatusesByIds_emptyInput_issuesNoStoreStatement() {
    // Empty status reads issue no store statements where the fixture can count them.
    assertEquals(0, countStoreStatements(() -> store().findStatusesByIds(List.of())));
  }

  @Test
  void findStatusesByIds_acceptsLimitSizedChunk() {
    // The documented maximum chunk returns every requested pending job.
    List<JobEntity> jobs = new ArrayList<>(JobCrudStore.STATUS_READ_LIMIT);
    for (int i = 0; i < JobCrudStore.STATUS_READ_LIMIT; i++) {
      var job = newPendingJob();
      job.setId(UuidV7Factory.create());
      jobs.add(job);
    }
    store().bulkInsert(jobs);
    var ids = jobs.stream().map(JobEntity::getId).toList();
    var statuses = store().findStatusesByIds(ids);
    var idsWithRepeat = new ArrayList<>(ids);
    idsWithRepeat.add(ids.get(0));
    assertEquals(statuses, store().findStatusesByIds(idsWithRepeat));
    assertEquals(JobCrudStore.STATUS_READ_LIMIT, statuses.size());
    for (var job : jobs) {
      assertEquals(JobStatus.PENDING, statuses.get(job.getId()));
    }
  }

  @Test
  void findStatusesByIds_overLimit_throws() {
    // Oversized chunks fail instead of silently truncating the read.
    List<UUID> ids = new ArrayList<>();
    for (int i = 0; i <= JobCrudStore.STATUS_READ_LIMIT; i++) {
      ids.add(UUID.randomUUID());
    }
    assertThrows(IllegalArgumentException.class, () -> store().findStatusesByIds(ids));
  }

  @Test
  void scheduledTimeSaveRejectsStaleSave() {
    JobEntity job = persist(newPendingJob());
    JobEntity stale = store().findById(job.getId()).orElseThrow();
    JobEntity current = store().findById(job.getId()).orElseThrow();
    Instant moved = Instant.now().plusSeconds(3600).truncatedTo(ChronoUnit.MILLIS);
    current.setScheduledTime(moved);
    store().save(current);
    assertNotEquals(stale.getVersion(), store().findById(job.getId()).orElseThrow().getVersion());
    assertStaleSaveRejected(stale);
    assertEquals(moved, store().findById(job.getId()).orElseThrow().getScheduledTime());
    current.setScheduledTime(moved.plusSeconds(60));
    store().save(current);
    assertEquals(
        moved.plusSeconds(60), store().findById(job.getId()).orElseThrow().getScheduledTime());
  }

  @Test
  void staleSaveMatchingCurrentHotFieldsIsRejected() {
    JobEntity job = persist(newPendingJob());
    JobEntity stale = store().findById(job.getId()).orElseThrow();
    assertTrue(store().tryPickUpJob(job.getId(), "node-a"));
    long claimSeq = store().findById(job.getId()).orElseThrow().getClaimSeq();
    assertTrue(store().resetRunningJob(job.getId(), "node-a", claimSeq));
    stale.setSupersededBy(UUID.randomUUID());
    assertStaleSaveRejected(stale);
    JobEntity after = store().findById(job.getId()).orElseThrow();
    assertEquals(JobStatus.PENDING, after.getStatus());
    assertNull(after.getSupersededBy());
  }
}
