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
package run.ratchet.store.mongodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobStatus;
import run.ratchet.api.RecurringMisfirePolicy;
import run.ratchet.api.RecurringOverlapPolicy;
import run.ratchet.api.WorkflowCondition;
import run.ratchet.api.exception.KeyNotFoundException;
import run.ratchet.api.exception.KeyProviderUnavailableException;
import run.ratchet.api.exception.PayloadDecryptionException;
import run.ratchet.spi.EncryptionContext;
import run.ratchet.spi.EncryptionKey;
import run.ratchet.spi.KeyProvider;
import run.ratchet.spi.PayloadEncryption;
import run.ratchet.spi.ProtectedSurface;
import run.ratchet.store.converter.EncryptionHolder;
import run.ratchet.store.entity.BatchEntity;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobLogEntity;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.entity.ResourcePermitEntity;
import run.ratchet.store.entity.WorkflowConditionEntity;
import run.ratchet.store.id.UuidV7Factory;
import run.ratchet.store.spi.RecurringClaimScan;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.store.spi.RecurringJobMetadata;
import run.ratchet.store.spi.RecurringScanPosition;
import run.ratchet.store.spi.StoredJob;
import run.ratchet.store.spi.StoredRecurringJob;
import run.ratchet.store.util.EncryptionEnvelope;
import run.ratchet.store.util.RecurringScan;
import run.ratchet.store.util.StoredDataFailure;

class DocumentMapperTest {

  private static JobEntity job(JobPayload payload) {
    JobEntity job = new JobEntity();
    job.setId(UuidV7Factory.create());
    job.setStatus(JobStatus.PENDING);
    job.setScheduledTime(Instant.parse("2026-01-01T00:00:00Z"));
    job.setJobType(JobExecutionType.SINGLE);
    job.setPriority(JobPriority.NORMAL);
    job.setAttempts(0);
    job.setMaxRetries(0);
    job.setBackoffPolicy(BackoffPolicy.NONE);
    job.setBackoffParamMs(0);
    job.setTimeoutSec(0);
    job.setCronExpr("");
    job.setZoneId("UTC");
    job.setPayload(payload);
    job.setParams(Map.of("tenant", "acme"));
    job.setTags(List.of("billing", "nightly"));
    job.setBusinessKey("order-1");
    job.setIdempotencyKey("idempotency-1");
    job.setCreatedAt(Instant.parse("2026-01-01T00:00:00Z"));
    job.setUpdatedAt(Instant.parse("2026-01-01T00:00:00Z"));
    job.setVersion(0);
    return job;
  }

  private static JobPayload payload(String target, String method) {
    return new JobPayload(target, method, "()V", true, List.of(), null);
  }

  private static Document legacyPayloadDocument(JobPayload payload) {
    return new Document("target", payload.target())
        .append("method", payload.method())
        .append("methodDescriptor", payload.methodDescriptor())
        .append("isStatic", payload.isStatic())
        .append("args", payload.args());
  }

  @Test
  void storedJobKeepsLiveMetadataAndTagsWhenParamsHaveWrongType() {
    Document doc = DocumentMapper.toDocument(job(payload("Target", "run")));
    doc.put("params", 42);
    var failure = assertThrows(ClassCastException.class, () -> DocumentMapper.toJobEntity(doc));
    assertEquals(StoredDataFailure.UNREADABLE, StoredDataFailure.classify(failure));
    var row = assertInstanceOf(StoredJob.Undecodable.class, DocumentMapper.toStoredJob(doc));
    assertEquals(DocumentMapper.toJobMetadata(doc), row.metadata());
    assertEquals(List.of("billing", "nightly"), row.tags());
    doc.put("job_type", "UNKNOWN");
    assertThrows(IllegalArgumentException.class, () -> DocumentMapper.toStoredJob(doc));
  }

  @Test
  void storedJobWaitsForAnUpgradeWhenANewerEnvelopeFollowsAnUnknownValue() {
    for (String field : SURFACES) {
      Document doc = liveDocument();
      doc.put("backoff_policy", "FUTURE");
      put(doc, field, NEWER_FRAME);
      assertEquals(StoredDataFailure.NEWER_ENVELOPE, failureOf(doc), field);
    }
    Document doc = liveDocument();
    doc.put("backoff_policy", "FUTURE");
    assertEquals(StoredDataFailure.UNREADABLE, failureOf(doc));
  }

  @Test
  void removedKeyDecodedFirstOutranksANewerEnvelope() {
    installKeys();
    Document doc = encryptedDocument();
    put(doc, "payload", testFrame(TestKeys.REMOVED));
    put(doc, "params", NEWER_FRAME);
    assertEquals(StoredDataFailure.UNREADABLE, failureOf(doc));
  }

  @Test
  void removedKeyBehindAnUnknownValueOutranksANewerEnvelope() {
    for (String field : SURFACES) {
      installKeys();
      Document doc = encryptedDocument();
      doc.put("backoff_policy", "FUTURE");
      put(doc, field, testFrame(TestKeys.REMOVED));
      put(doc, otherSurface(field), NEWER_FRAME);
      var cause = undecodable(doc).cause();
      assertTrue(hasCause(cause, KeyNotFoundException.class), field);
      assertEquals(StoredDataFailure.UNREADABLE, StoredDataFailure.classify(cause));
      assertTrue(keepsFirstError(cause), field);
    }
  }

  @Test
  void keyServiceOutageBehindAnUnknownValueFailsTheStoredJob() {
    for (String field : SURFACES) {
      TestKeys keys = installKeys();
      Document doc = encryptedDocument();
      doc.put("backoff_policy", "FUTURE");
      put(doc, field, testFrame(TestKeys.OFFLINE));
      put(doc, otherSurface(field), NEWER_FRAME);
      var failure =
          assertThrows(RuntimeException.class, () -> DocumentMapper.toStoredJob(doc), field);
      assertSame(keys.outages.get(0), failure);
      assertTrue(keepsFirstError(failure), field);
    }
  }

  @Test
  void newerEnvelopeDecodedFirstDoesNotHideARemovedKey() {
    installKeys();
    Document newerFirst = encryptedDocument();
    put(newerFirst, "payload", NEWER_FRAME);
    put(newerFirst, "on_success_payload", testFrame(TestKeys.REMOVED));
    assertEquals(StoredDataFailure.UNREADABLE, failureOf(newerFirst));
    Document removedFirst = encryptedDocument();
    put(removedFirst, "payload", testFrame(TestKeys.REMOVED));
    put(removedFirst, "on_success_payload", NEWER_FRAME);
    assertEquals(StoredDataFailure.UNREADABLE, failureOf(removedFirst));
  }

  @Test
  void newerEnvelopeDecodedFirstDoesNotHideAKeyServiceOutage() {
    TestKeys keys = installKeys();
    Document doc = encryptedDocument();
    put(doc, "payload", NEWER_FRAME);
    put(doc, "on_failure_payload", testFrame(TestKeys.OFFLINE));
    var thrown = assertThrows(RuntimeException.class, () -> DocumentMapper.toStoredJob(doc));
    assertSame(keys.outages.get(0), thrown);
  }

  @Test
  void everyParameterValueCountsBehindAnUnknownValue() {
    installKeys();
    String removed = testFrame(TestKeys.REMOVED);
    String offline = testFrame(TestKeys.OFFLINE);
    assertParams(true, StoredDataFailure.UNREADABLE, NEWER_FRAME, removed);
    assertParams(true, StoredDataFailure.OUTAGE, NEWER_FRAME, offline);
    assertParams(true, StoredDataFailure.UNREADABLE, offline, removed);
  }

  @Test
  void everyParameterValueCountsBehindANewerEnvelope() {
    installKeys();
    assertParams(false, StoredDataFailure.UNREADABLE, NEWER_FRAME, testFrame(TestKeys.REMOVED));
    assertParams(false, StoredDataFailure.OUTAGE, NEWER_FRAME, testFrame(TestKeys.OFFLINE));
  }

  @Test
  void aPermanentFailureDecodedFirstMakesNoFurtherLookups() {
    String unknownEngine = testFrame("retired", TestKeys.REMOVED);
    for (String first : List.of(testFrame(TestKeys.REMOVED), unknownEngine)) {
      TestKeys keys = installKeys();
      assertEquals(StoredDataFailure.UNREADABLE, failureOf(everySurface(first)), first);
      assertEquals(first.equals(unknownEngine) ? 0 : 1, keys.lookups, first);
    }
  }

  @Test
  void anOutageDecodedFirstDoesNotHideARemovedKey() {
    TestKeys keys = installKeys();
    Document outageFirst = encryptedDocument();
    put(outageFirst, "payload", testFrame(TestKeys.OFFLINE));
    put(outageFirst, "on_success_payload", testFrame(TestKeys.REMOVED));
    var cause = undecodable(outageFirst).cause();
    assertTrue(hasCause(cause, KeyNotFoundException.class));
    assertTrue(Arrays.asList(cause.getSuppressed()).contains(keys.outages.get(0)));
    Document removedFirst = encryptedDocument();
    put(removedFirst, "payload", testFrame(TestKeys.REMOVED));
    put(removedFirst, "on_success_payload", testFrame(TestKeys.OFFLINE));
    assertEquals(StoredDataFailure.UNREADABLE, failureOf(removedFirst));
  }

  @Test
  void anOutageDecodedFirstIsThrownWhenNothingRanksWorse() {
    TestKeys keys = installKeys();
    Document row = encryptedDocument();
    put(row, "payload", testFrame(TestKeys.OFFLINE));
    put(row, "on_success_payload", NEWER_FRAME);
    var thrown = assertThrows(RuntimeException.class, () -> DocumentMapper.toStoredJob(row));
    assertSame(keys.outages.get(0), thrown);
  }

  @Test
  void anOutageDecodedFirstLooksUpEachProtectedValueOnceMore() {
    TestKeys keys = installKeys();
    Document row = encryptedDocument();
    put(row, "payload", testFrame(TestKeys.OFFLINE));
    put(row, "on_success_payload", testFrame("gone-success"));
    put(row, "on_failure_payload", testFrame("gone-failure"));
    row.put("params", new Document("p0", testFrame("gone-p0")).append("p1", testFrame("gone-p1")));
    assertEquals(StoredDataFailure.UNREADABLE, failureOf(row));
    assertEquals(
        List.of("gone-failure", "gone-p0", "gone-p1", "gone-success", "offline", "offline"),
        keys.requested.stream().sorted().toList());
  }

  @Test
  void strictReadLetsARemovedCallbackKeyOutrankAPayloadOutage() {
    TestKeys keys = installKeys();
    Document doc = encryptedDocument();
    put(doc, "payload", testFrame(TestKeys.OFFLINE));
    put(doc, "on_success_payload", testFrame(TestKeys.REMOVED));

    var failure = strictFailure(doc);
    assertEquals(StoredDataFailure.UNREADABLE, StoredDataFailure.classify(failure));
    assertTrue(hasCause(failure, KeyNotFoundException.class));
    assertTrue(Arrays.asList(failure.getSuppressed()).contains(keys.outages.get(0)));
  }

  @Test
  void strictReadChecksCallbacksAfterANewerEnvelopeOrAnUnknownBackoffPolicy() {
    installKeys();
    Document newer = encryptedDocument();
    put(newer, "payload", NEWER_FRAME);
    Document damaged = encryptedDocument();
    damaged.put("backoff_policy", "FUTURE");
    for (Document doc : List.of(newer, damaged)) {
      put(doc, "on_success_payload", testFrame(TestKeys.OFFLINE));
      assertEquals(StoredDataFailure.OUTAGE, StoredDataFailure.classify(strictFailure(doc)));

      put(doc, "on_success_payload", testFrame(TestKeys.REMOVED));
      var failure = strictFailure(doc);
      assertEquals(StoredDataFailure.UNREADABLE, StoredDataFailure.classify(failure));
      assertTrue(hasCause(failure, KeyNotFoundException.class));
    }
  }

  @Test
  void strictReadStopsAtARemovedKeyInThePayload() {
    TestKeys keys = installKeys();
    var failure = strictFailure(everySurface(testFrame(TestKeys.REMOVED)));
    assertEquals(StoredDataFailure.UNREADABLE, StoredDataFailure.classify(failure));
    assertTrue(hasCause(failure, KeyNotFoundException.class));
    assertEquals(List.of(TestKeys.REMOVED), keys.requested);
  }

  @Test
  void anUnexpectedKeyFailureMarksOnlyTheRecurringSchedule() {
    Document doc = recurringDocument();
    put(doc, "payload", testFrame(TestKeys.BROKEN));
    installKeys();
    assertInstanceOf(IllegalStateException.class, recurringUndecodable(doc).cause());
    assertInstanceOf(IllegalStateException.class, scannedAside(doc));
  }

  @Test
  void anUnexpectedRecurringFailureDoesNotHideARemovedKey() {
    Document doc = recurringDocument();
    put(doc, "payload", testFrame(TestKeys.BROKEN));
    put(doc, "on_success_payload", testFrame(TestKeys.REMOVED));
    installKeys();
    assertInstanceOf(KeyNotFoundException.class, recurringUndecodable(doc).cause());
    assertInstanceOf(KeyNotFoundException.class, scannedAside(doc));
  }

  @Test
  void anUnexpectedRecurringFailureDoesNotHideAnOutage() {
    Document doc = recurringDocument();
    put(doc, "payload", testFrame(TestKeys.BROKEN));
    put(doc, "on_success_payload", testFrame(TestKeys.OFFLINE));
    installKeys();
    var listed =
        assertThrows(RuntimeException.class, () -> DocumentMapper.toStoredRecurringJob(doc));
    assertEquals(StoredDataFailure.OUTAGE, StoredDataFailure.classify(listed));
    var scanned = assertThrows(RuntimeException.class, () -> scan(doc));
    assertEquals(StoredDataFailure.OUTAGE, StoredDataFailure.classify(scanned));
  }

  @Test
  void aRecurringOutageReadFirstDoesNotHideARemovedKey() {
    Document outageFirst = recurringDocument();
    put(outageFirst, "payload", testFrame(TestKeys.OFFLINE));
    put(outageFirst, "on_success_payload", testFrame(TestKeys.REMOVED));
    Document removedFirst = recurringDocument();
    put(removedFirst, "payload", testFrame(TestKeys.REMOVED));
    put(removedFirst, "on_success_payload", testFrame(TestKeys.OFFLINE));
    TestKeys keys = installKeys();

    var cause = recurringUndecodable(outageFirst).cause();
    assertTrue(hasCause(cause, KeyNotFoundException.class));
    assertTrue(Arrays.asList(cause.getSuppressed()).contains(keys.outages.get(0)));
    assertEquals(
        List.of("offline", "offline", "removed"), keys.requested.stream().sorted().toList());
    assertTrue(hasCause(scannedAside(outageFirst), KeyNotFoundException.class));

    keys.requested.clear();
    assertTrue(hasCause(recurringUndecodable(removedFirst).cause(), KeyNotFoundException.class));
    assertEquals(List.of("removed"), keys.requested);
    assertTrue(hasCause(scannedAside(removedFirst), KeyNotFoundException.class));
  }

  @Test
  void aRecurringOutageReadFirstIsThrownWhenNothingRanksWorse() {
    Document doc = recurringDocument();
    put(doc, "payload", testFrame(TestKeys.OFFLINE));
    put(doc, "on_success_payload", NEWER_FRAME);
    TestKeys keys = installKeys();
    var listed =
        assertThrows(RuntimeException.class, () -> DocumentMapper.toStoredRecurringJob(doc));
    assertSame(keys.outages.get(0), listed);
    var scanned = assertThrows(RuntimeException.class, () -> scan(doc));
    assertEquals(StoredDataFailure.OUTAGE, StoredDataFailure.classify(scanned));
  }

  @Test
  void aRecurringOutageAfterAnUnknownOrNewerValueIsThrown() {
    Document unknownFirst = recurringDocument();
    unknownFirst.put("backoff_policy", "FUTURE");
    put(unknownFirst, "payload", testFrame(TestKeys.OFFLINE));
    Document newerFirst = recurringDocument();
    put(newerFirst, "payload", NEWER_FRAME);
    put(newerFirst, "on_failure_payload", testFrame(TestKeys.OFFLINE));
    installKeys();
    for (Document doc : List.of(unknownFirst, newerFirst)) {
      var listed =
          assertThrows(RuntimeException.class, () -> DocumentMapper.toStoredRecurringJob(doc));
      assertEquals(StoredDataFailure.OUTAGE, StoredDataFailure.classify(listed));
      var scanned = assertThrows(RuntimeException.class, () -> scan(doc));
      assertEquals(StoredDataFailure.OUTAGE, StoredDataFailure.classify(scanned));
    }
  }

  @Test
  void aRecurringDocumentWithoutAPayloadIsUnreadableToTheListAndTheClaim() {
    Document missing = recurringDocument();
    missing.remove("payload");
    Document nullValue = recurringDocument();
    nullValue.put("payload", null);
    Document jsonNull = recurringDocument();
    jsonNull.put("payload", "null");
    Document empty = recurringDocument();
    empty.put("payload", "");
    installKeys();
    for (Document doc : List.of(missing, nullValue, jsonNull, empty)) {
      String name = String.valueOf(doc.get("payload"));
      var cause = recurringUndecodable(doc).cause();
      assertInstanceOf(IllegalArgumentException.class, cause, name);
      assertEquals(StoredDataFailure.UNREADABLE, StoredDataFailure.classify(cause), name);
      assertInstanceOf(IllegalArgumentException.class, scannedAside(doc), name);
    }

    put(missing, "on_success_payload", testFrame(TestKeys.REMOVED));
    assertTrue(hasCause(recurringUndecodable(missing).cause(), KeyNotFoundException.class));
    assertTrue(hasCause(scannedAside(missing), KeyNotFoundException.class));
  }

  /** The claim copies the tags to the jobs it fires, so the list reads them as the claim does. */
  @Test
  void aRecurringDocumentWithDamagedTagsIsUnreadableToTheListAndTheClaim() {
    installKeys();
    for (Object tags : List.of(List.of("nightly", 17), Arrays.asList("nightly", null), "nightly")) {
      Document doc = recurringDocument();
      doc.put("tags", tags);
      var cause = recurringUndecodable(doc).cause();
      assertInstanceOf(IllegalArgumentException.class, cause, String.valueOf(tags));
      assertEquals(StoredDataFailure.UNREADABLE, StoredDataFailure.classify(cause));
      assertInstanceOf(IllegalArgumentException.class, scannedAside(doc), String.valueOf(tags));
    }

    Document removedKey = recurringDocument();
    removedKey.put("tags", Arrays.asList("nightly", null));
    put(removedKey, "on_failure_payload", testFrame(TestKeys.REMOVED));
    assertTrue(hasCause(recurringUndecodable(removedKey).cause(), KeyNotFoundException.class));
    assertTrue(hasCause(scannedAside(removedKey), KeyNotFoundException.class));
  }

  @Test
  void aRecurringNewerEnvelopeAfterAnUnknownValueWaitsForAnUpgradedNode() {
    Document doc = recurringDocument();
    doc.put("backoff_policy", "FUTURE");
    put(doc, "on_failure_payload", NEWER_FRAME);
    installKeys();
    var cause = recurringUndecodable(doc).cause();
    assertEquals(StoredDataFailure.NEWER_ENVELOPE, StoredDataFailure.classify(cause));
    assertEquals(StoredDataFailure.NEWER_ENVELOPE, StoredDataFailure.classify(scannedAside(doc)));
  }

  @Test
  void traceContextDropsAValueThatIsNull() {
    Document row = liveDocument();
    row.put(
        "trace_context",
        new Document("traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")
            .append("tracestate", null));
    var job = assertInstanceOf(StoredJob.Decoded.class, DocumentMapper.toStoredJob(row)).job();
    assertEquals(
        Map.of("traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"),
        job.getTraceContext());
  }

  @Test
  void aNewerEnvelopeDecodedFirstLooksUpEachOtherFieldOnce() {
    TestKeys keys = installKeys();
    assertEquals(StoredDataFailure.UNREADABLE, failureOf(everySurface(NEWER_FRAME)));
    assertEquals(3, keys.lookups);
  }

  @Test
  void eachFieldIsCheckedWithItsOwnBinding() {
    TestKeys keys = installKeys();
    Document doc = encryptedDocument();
    put(doc, "payload", sealed(ProtectedSurface.PAYLOAD_ARGS));
    put(doc, "on_success_payload", sealed(ProtectedSurface.ON_SUCCESS_PAYLOAD));
    put(doc, "on_failure_payload", sealed(ProtectedSurface.ON_FAILURE_PAYLOAD));
    put(doc, "params", sealed(ProtectedSurface.PARAM_VALUE));
    assertInstanceOf(StoredJob.Decoded.class, DocumentMapper.toStoredJob(doc));
    assertEquals(4, keys.lookups);
    keys.lookups = 0;
    put(doc, "payload", NEWER_FRAME);
    assertEquals(StoredDataFailure.NEWER_ENVELOPE, failureOf(doc));
    assertEquals(3, keys.lookups);
  }

  @Test
  void unknownJobTypeOrStatusStillFailsTheStoredJob() {
    for (String field : List.of("job_type", "status")) {
      for (String frame : List.of(NEWER_FRAME, testFrame(TestKeys.REMOVED))) {
        installKeys();
        Document doc = encryptedDocument();
        doc.put(field, "FUTURE");
        put(doc, "payload", frame);
        assertThrows(RuntimeException.class, () -> DocumentMapper.toStoredJob(doc), field);
      }
    }
  }

  @AfterEach
  void disableEncryption() {
    EncryptionHolder.disable();
  }

  private static final UUID JOB_ID = UUID.fromString("019ae3d1-3f82-7e18-9f09-a9f000000032");

  private static final List<String> SURFACES =
      List.of("payload", "on_success_payload", "on_failure_payload", "params");

  private static final String NEWER_FRAME =
      EncryptionEnvelope.MARKER
          + Base64.getUrlEncoder().withoutPadding().encodeToString(new byte[] {2, 0, 0, 0, 0});

  private static void assertParams(
      boolean unknownValue, StoredDataFailure expected, String first, String second) {
    for (List<String> values : List.of(List.of(first, second), List.of(second, first))) {
      Document doc = encryptedDocument();
      if (unknownValue) doc.put("backoff_policy", "FUTURE");
      doc.put("params", new Document("p0", values.get(0)).append("p1", values.get(1)));
      assertVerdict(expected, doc, values.toString());
    }
  }

  /** Puts {@code first} in the payload and a removed-key frame in every other protected field. */
  private static Document everySurface(String first) {
    Document doc = encryptedDocument();
    put(doc, "payload", first);
    for (String field : SURFACES.subList(1, SURFACES.size())) {
      put(doc, field, testFrame(TestKeys.REMOVED));
    }
    return doc;
  }

  private static Document liveDocument() {
    Document doc = DocumentMapper.toDocument(job(payload("Target", "run")));
    doc.put("_id", JOB_ID);
    return doc;
  }

  private static Document encryptedDocument() {
    Document doc = liveDocument();
    doc.put("encrypted_payload", true);
    return doc;
  }

  /** A recurring master whose payload decrypts under the working key. */
  private static Document recurringDocument() {
    Document doc =
        DocumentMapper.toRecurringDocument(recurringDefinition(RecurringMisfirePolicy.defaults()));
    doc.put("_id", JOB_ID);
    doc.put("encrypted_payload", true);
    put(doc, "payload", sealed(ProtectedSurface.PAYLOAD_ARGS));
    return doc;
  }

  private static StoredRecurringJob.Undecodable recurringUndecodable(Document doc) {
    var stored =
        assertInstanceOf(
            StoredRecurringJob.Undecodable.class, DocumentMapper.toStoredRecurringJob(doc));
    assertEquals(JOB_ID, stored.metadata().id());
    return stored;
  }

  /** Returns the failure that the claim scan set the master aside with. */
  private static RuntimeException scannedAside(Document doc) {
    var unreadable = scan(doc).unreadable();
    assertEquals(1, unreadable.size());
    return unreadable.get(0).cause();
  }

  /** Runs the claim scan over one document, with the decode and rank functions of the store. */
  private static RecurringClaimScan scan(Document doc) {
    RecurringScan scan = new RecurringScan(1, master -> true);
    scan.examine(
        new RecurringScanPosition(0, Instant.EPOCH, JOB_ID),
        null,
        () -> DocumentMapper.decodeRecurringMaster(doc),
        failure -> DocumentMapper.rankArgsSurfaces(doc, failure));
    return scan.result(List.of(), true);
  }

  /** A frame under the working key that decrypts only for this job and {@code surface}. */
  private static String sealed(ProtectedSurface surface) {
    return EncryptionEnvelope.encode(
        EncryptionEnvelope.canonicalHeader(TestEngine.ID, TestKeys.GOOD, new byte[0]),
        new byte[] {(byte) surface.ordinal()});
  }

  private static void put(Document doc, String field, String frame) {
    doc.put(field, field.equals("params") ? new Document("p0", frame) : framedArgs(frame));
  }

  private static String otherSurface(String field) {
    return field.equals("params") ? "payload" : "params";
  }

  private static TestKeys installKeys() {
    TestKeys keys = new TestKeys();
    EncryptionHolder.install(List.of(new TestEngine()), TestEngine.ID, keys, false);
    return keys;
  }

  private static String testFrame(String keyId) {
    return testFrame(TestEngine.ID, keyId);
  }

  private static String testFrame(String algorithmId, String keyId) {
    return EncryptionEnvelope.encode(
        EncryptionEnvelope.canonicalHeader(algorithmId, keyId, new byte[0]), new byte[] {1});
  }

  private static String framedArgs(String frame) {
    return """
        {"target":"Target","method":"run","methodDescriptor":"()V","isStatic":true,"args":"%s"}
        """
        .formatted(frame);
  }

  private static boolean hasCause(Throwable failure, Class<? extends Throwable> type) {
    for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
      if (type.isInstance(cause)) return true;
    }
    return false;
  }

  /** True when the unknown backoff policy that failed first is still attached. */
  private static boolean keepsFirstError(Throwable decided) {
    return Arrays.stream(decided.getSuppressed())
        .anyMatch(
            kept -> String.valueOf(kept.getMessage()).contains("FUTURE") || keepsFirstError(kept));
  }

  /** Expects an outage to be thrown and any other failure to come back as an unreadable job. */
  private static void assertVerdict(StoredDataFailure expected, Document doc, String message) {
    if (expected == StoredDataFailure.OUTAGE) {
      var thrown =
          assertThrows(RuntimeException.class, () -> DocumentMapper.toStoredJob(doc), message);
      assertEquals(expected, StoredDataFailure.classify(thrown), message);
    } else {
      assertEquals(expected, failureOf(doc), message);
    }
  }

  private static RuntimeException strictFailure(Document doc) {
    return assertThrows(RuntimeException.class, () -> DocumentMapper.toJobEntity(doc));
  }

  private static StoredDataFailure failureOf(Document doc) {
    return StoredDataFailure.classify(undecodable(doc).cause());
  }

  private static StoredJob.Undecodable undecodable(Document doc) {
    return assertInstanceOf(StoredJob.Undecodable.class, DocumentMapper.toStoredJob(doc));
  }

  /** Decrypts a value only for this job and the surface its one-byte body names. */
  private static final class TestEngine implements PayloadEncryption {
    static final String ID = "test";

    @Override
    public String algorithmId() {
      return ID;
    }

    @Override
    public byte[] encrypt(byte[] plaintext, EncryptionContext ctx) {
      throw new UnsupportedOperationException();
    }

    @Override
    public byte[] decrypt(byte[] ciphertext, EncryptionContext ctx) {
      if (ciphertext.length != 1
          || ciphertext[0] != ctx.surface().ordinal()
          || !JOB_ID.equals(ctx.jobId())) {
        throw new PayloadDecryptionException("bound to another value");
      }
      String plain = ctx.surface() == ProtectedSurface.PARAM_VALUE ? "acme" : "[]";
      return plain.getBytes(StandardCharsets.UTF_8);
    }
  }

  /** Counts lookups. Only the good key resolves; the others are removed or behind an outage. */
  private static final class TestKeys implements KeyProvider {
    static final String GOOD = "good";
    static final String REMOVED = "removed";
    static final String OFFLINE = "offline";
    static final String BROKEN = "broken-state";
    int lookups;
    final List<String> requested = new ArrayList<>();
    final List<KeyProviderUnavailableException> outages = new ArrayList<>();

    @Override
    public EncryptionKey currentKey() {
      throw new UnsupportedOperationException();
    }

    @Override
    public EncryptionKey keyById(String keyId) {
      lookups++;
      requested.add(keyId);
      if (GOOD.equals(keyId)) return () -> GOOD;
      if (BROKEN.equals(keyId)) throw new IllegalStateException(keyId);
      if (OFFLINE.equals(keyId)) {
        var outage = new KeyProviderUnavailableException("key service down");
        outages.add(outage);
        throw outage;
      }
      throw new KeyNotFoundException(keyId);
    }
  }

  @Test
  void storedJobIsUndecodableWhenAParameterValueIsNull() {
    Document doc = DocumentMapper.toDocument(job(payload("Target", "run")));
    Map<String, Object> map = new HashMap<>();
    map.put("reference", null);
    doc.put("params", new Document(map));
    var failure =
        assertThrows(IllegalArgumentException.class, () -> DocumentMapper.toJobEntity(doc));
    assertEquals(StoredDataFailure.UNREADABLE, StoredDataFailure.classify(failure));
    assertInstanceOf(StoredJob.Undecodable.class, DocumentMapper.toStoredJob(doc));
  }

  @Test
  void archivedStoredJobKeepsArchiveFieldsWhenResultHasWrongType() {
    UUID id = UUID.randomUUID();
    Document doc =
        new Document("original_job_id", id)
            .append("final_status", "SUCCEEDED")
            .append("job_type", "SINGLE")
            .append("job_result", 42);
    var failure =
        assertThrows(ClassCastException.class, () -> DocumentMapper.archivedDocToJobEntity(doc));
    assertEquals(StoredDataFailure.UNREADABLE, StoredDataFailure.classify(failure));
    var row =
        assertInstanceOf(StoredJob.Undecodable.class, DocumentMapper.archivedDocToStoredJob(doc));
    assertEquals(id, row.metadata().getId());
    assertEquals(JobStatus.SUCCEEDED, row.metadata().getStatus());
    assertTrue(row.tags().isEmpty());
    doc.put("final_status", "UNKNOWN");
    assertThrows(IllegalArgumentException.class, () -> DocumentMapper.archivedDocToStoredJob(doc));
  }

  @Test
  void documentShapedPayloadRejectsNonNumericRuntimeIndex() {
    JobPayload payload =
        new JobPayload(
            "Target",
            "callback",
            "(Ljava/lang/Object;)V",
            true,
            Arrays.asList((Object) null),
            List.of(0));
    Document doc = DocumentMapper.toDocument(job(payload));
    doc.put("payload", legacyPayloadDocument(payload).append("runtimeArgIndexes", List.of("zero")));
    Exception error = assertThrows(Exception.class, () -> DocumentMapper.toJobEntity(doc));
    Throwable cause = error;
    while (!(cause instanceof IllegalArgumentException) && cause.getCause() != null) {
      cause = cause.getCause();
    }
    assertTrue(cause.getMessage().contains("java.lang.String: zero"), cause.getMessage());
  }

  @Test
  void documentShapedPayloadRetainsRuntimeIndexesIncludingNumericValues() {
    JobPayload payload =
        new JobPayload(
            "Target",
            "callback",
            "(Ljava/lang/String;Ljava/lang/Object;)V",
            true,
            Arrays.asList("c", null),
            Arrays.asList(null, 0));
    Document doc = DocumentMapper.toDocument(job(payload));
    doc.put(
        "payload",
        legacyPayloadDocument(payload).append("runtimeArgIndexes", Arrays.asList(null, 0L)));
    assertEquals(payload, DocumentMapper.toJobEntity(doc).getPayload());
    assertEquals(
        payload, DocumentMapper.toJobEntity(DocumentMapper.toDocument(job(payload))).getPayload());
  }

  @Test
  void storesJobPayloadsAsSharedJsonStrings() {
    JobPayload payload = payload("com.example.Job", "run");
    JobEntity job = job(payload);

    Document doc = DocumentMapper.toDocument(job);
    JobEntity reloaded = DocumentMapper.toJobEntity(doc);

    assertInstanceOf(String.class, doc.get("payload"));
    assertEquals(JobPriority.NORMAL.persistedCode(), doc.getInteger("priority"));
    assertEquals(payload, reloaded.getPayload());
    assertEquals(job.getId(), reloaded.getId());
    assertEquals(JobStatus.PENDING, reloaded.getStatus());
    assertEquals(JobExecutionType.SINGLE, reloaded.getJobType());
    assertEquals(JobPriority.NORMAL, reloaded.getPriority());
    assertEquals(job.getScheduledTime(), reloaded.getScheduledTime());
    assertEquals(job.getTags(), reloaded.getTags());
    assertEquals(job.getParams(), reloaded.getParams());
    assertEquals("order-1", reloaded.getBusinessKey());
  }

  @Test
  void writesExistingJobDefaultsForNullDefaultedFields() {
    JobEntity job = job(null);
    job.setStatus(null);
    job.setCronExpr(null);
    job.setZoneId(null);
    job.setTags(null);
    job.setVersion(null);

    Document doc = DocumentMapper.toDocument(job);

    assertEquals("PENDING", doc.getString("status"));
    assertEquals("", doc.getString("cron_expr"));
    assertEquals("UTC", doc.getString("zone_id"));
    assertEquals(List.of(), doc.getList("tags", String.class));
    assertEquals(0, doc.getInteger("version"));
  }

  @Test
  void readsMissingOrNullClaimSequenceAsZero() {
    Document doc = DocumentMapper.toDocument(job(null));
    doc.remove("claim_seq");
    assertEquals(0L, DocumentMapper.toJobEntity(doc).getClaimSeq());

    doc.put("claim_seq", null);
    assertEquals(0L, DocumentMapper.toJobEntity(doc).getClaimSeq());
    assertEquals(0L, DocumentMapper.toJobMetadata(doc).getClaimSeq());
  }

  @Test
  void readsMissingOrInvalidJobPriorityAsNormal() {
    Document doc = DocumentMapper.toDocument(job(null));
    doc.remove("priority");

    assertEquals(JobPriority.NORMAL, DocumentMapper.toJobEntity(doc).getPriority());

    doc.put("priority", -1);
    assertEquals(JobPriority.NORMAL, DocumentMapper.toJobEntity(doc).getPriority());
  }

  @Test
  void rejectsMissingRequiredEnumWithFieldContext() {
    Document doc = DocumentMapper.toDocument(job(null));
    doc.remove("status");

    IllegalArgumentException thrown =
        assertThrows(IllegalArgumentException.class, () -> DocumentMapper.toJobEntity(doc));

    assertEquals("Required enum field 'status' is null for JobStatus", thrown.getMessage());
  }

  @Test
  void readsTraceContextWithoutUncheckedCasts() {
    JobEntity job = job(payload("com.example.TraceJob", "run"));
    job.setTraceContext(Map.of("traceparent", "00-abc-def-01"));

    JobEntity reloaded = DocumentMapper.toJobEntity(DocumentMapper.toDocument(job));

    assertEquals(job.getTraceContext(), reloaded.getTraceContext());
  }

  @Test
  void workflowConditionRoundTripsDefinitionOrderAndDefaultsLegacyDocumentsToZero() {
    WorkflowConditionEntity condition = new WorkflowConditionEntity();
    condition.setId(UuidV7Factory.create());
    condition.setParentJobId(UUID.randomUUID());
    condition.setChildJobId(UUID.randomUUID());
    condition.setConditionType(WorkflowCondition.ConditionType.SUCCESS);
    condition.setConditionPriority(5);
    condition.setDefinitionOrder(3);
    condition.setCreatedAt(Instant.parse("2026-07-12T00:00:00Z"));

    Document document = DocumentMapper.toDocument(condition);
    assertEquals(3, DocumentMapper.toWorkflowConditionEntity(document).getDefinitionOrder());

    document.remove("definition_order");
    assertEquals(
        0,
        DocumentMapper.toWorkflowConditionEntity(document).getDefinitionOrder(),
        "workflow documents written before definition order should use the legacy fallback");
  }

  @Test
  void readsLegacyDocumentJobPayloads() {
    JobEntity job = job(null);
    JobPayload payload = payload("com.example.LegacyJob", "execute");
    Document doc = DocumentMapper.toDocument(job);
    doc.put("payload", legacyPayloadDocument(payload));

    assertEquals(payload, DocumentMapper.toJobEntity(doc).getPayload());
  }

  @Test
  void readsMissingAndEmptyJobPayloadsAsNull() {
    Document missing = DocumentMapper.toDocument(job(null));
    missing.remove("payload");

    Document empty = DocumentMapper.toDocument(job(null));
    empty.put("payload", "");

    assertNull(DocumentMapper.toJobEntity(missing).getPayload());
    assertNull(DocumentMapper.toJobEntity(empty).getPayload());
  }

  @Test
  void recurringMetadataReadsOnlySummaryFields() {
    Document doc =
        DocumentMapper.toRecurringDocument(recurringDefinition(RecurringMisfirePolicy.defaults()));
    var expected = RecurringJobMetadata.of(DocumentMapper.toRecurringJobDefinition(doc));
    for (String key :
        List.of(
            "payload",
            "on_success_payload",
            "on_failure_payload",
            "backoff_policy",
            "misfire_policy")) {
      doc.put(key, 42);
    }
    assertEquals(expected, DocumentMapper.recurringMetadata(doc));

    // The claim sets such a schedule aside, so the list must still return it.
    for (String key :
        List.of("business_key", "is_paused", "priority", "max_retries", "next_fire")) {
      doc.put(key, List.of(42));
    }
    var row =
        assertInstanceOf(
            StoredRecurringJob.Undecodable.class, DocumentMapper.toStoredRecurringJob(doc));
    assertEquals(expected.id(), row.metadata().id());
    assertNull(row.metadata().businessKey());
    assertNull(row.metadata().nextFire());
    assertEquals(expected.createdAt(), row.metadata().createdAt());
    assertEquals(StoredDataFailure.UNREADABLE, StoredDataFailure.classify(row.cause()));
  }

  @Test
  void roundTripsRecurringMisfirePolicy() {
    RecurringJobDefinition definition = recurringDefinition(RecurringMisfirePolicy.catchUp(4));

    Document doc = DocumentMapper.toRecurringDocument(definition);
    RecurringJobDefinition reloaded = DocumentMapper.toRecurringJobDefinition(doc);

    assertEquals("CATCH_UP", doc.getString("misfire_policy"));
    assertEquals(4, doc.getInteger("max_catch_up_executions"));
    assertEquals(definition.misfirePolicy(), reloaded.misfirePolicy());
  }

  @Test
  void readsARecurringDocumentWithoutAnOverlapPolicyAsAllow() {
    Document doc =
        DocumentMapper.toRecurringDocument(recurringDefinition(RecurringMisfirePolicy.defaults()));
    assertEquals("ALLOW", doc.getString("overlap_policy"));
    doc.put("overlap_policy", "SKIP");
    assertEquals(
        RecurringOverlapPolicy.SKIP, DocumentMapper.toRecurringJobDefinition(doc).overlapPolicy());

    doc.remove("overlap_policy");

    assertEquals(
        RecurringOverlapPolicy.ALLOW, DocumentMapper.toRecurringJobDefinition(doc).overlapPolicy());
  }

  @Test
  void recurringDocumentCanonicalizesNewTargetAndPreservesStoredSpelling() {
    String target = "a".repeat(64);
    String padded = " " + target + " ";
    RecurringJobDefinition definition =
        recurringDefinition(RecurringMisfirePolicy.defaults(), padded);

    Document doc = DocumentMapper.toRecurringDocument(definition);

    assertEquals(target, doc.getString("execution_target"));
    doc.put("execution_target", padded);
    assertEquals(padded, DocumentMapper.toRecurringJobDefinition(doc).executionTarget());
  }

  @Test
  void readsLegacyRecurringDocumentWithDefaultMisfirePolicy() {
    Document doc =
        DocumentMapper.toRecurringDocument(recurringDefinition(RecurringMisfirePolicy.skip()));
    doc.remove("misfire_policy");
    doc.remove("max_catch_up_executions");

    RecurringJobDefinition reloaded = DocumentMapper.toRecurringJobDefinition(doc);

    assertEquals(RecurringMisfirePolicy.defaults(), reloaded.misfirePolicy());
  }

  @Test
  void wrapsUnsupportedPayloadStorageTypeWithMappingException() {
    Document doc = DocumentMapper.toDocument(job(null));
    doc.put("payload", 42);

    DocumentMapper.MappingException thrown =
        assertThrows(DocumentMapper.MappingException.class, () -> DocumentMapper.toJobEntity(doc));

    assertTrue(thrown.getMessage().contains("Unsupported MongoDB job payload type"));
    assertTrue(thrown.getMessage().contains("Integer"));
    assertFalse(thrown.getMessage().contains("java.lang.Integer"));
  }

  @Test
  void wrapsMalformedSerializedPayloadWithMappingException() {
    Document doc = DocumentMapper.toDocument(job(null));
    doc.put("payload", "{not-json");

    DocumentMapper.MappingException thrown =
        assertThrows(DocumentMapper.MappingException.class, () -> DocumentMapper.toJobEntity(doc));

    assertTrue(thrown.getMessage().contains("Could not deserialize MongoDB job payload"));
  }

  @Test
  void rejectsMalformedLegacyPayloadArgs() {
    JobPayload payload = payload("com.example.LegacyJob", "execute");
    Document legacyPayload = legacyPayloadDocument(payload);
    legacyPayload.put("args", "not-a-list");

    IllegalArgumentException thrown =
        assertThrows(
            IllegalArgumentException.class,
            () -> DocumentMapper.storedValueToPayload(legacyPayload));

    assertEquals(
        "Expected MongoDB payload args list, got: class java.lang.String", thrown.getMessage());
  }

  @Test
  void roundTripsLiteralStoredSignalAndTarget() {
    Document doc = DocumentMapper.toDocument(job(null));
    doc.put("signal_key", "approval ");
    doc.put("execution_target", "platform ");
    JobEntity reloaded = DocumentMapper.toJobEntity(doc);
    Document written = DocumentMapper.toDocument(reloaded);

    assertEquals("approval ", reloaded.getSignalKey());
    assertEquals("approval ", written.getString("signal_key"));
    assertEquals("platform ", reloaded.getExecutionTarget());
    assertEquals("platform ", written.getString("execution_target"));
  }

  @Test
  void roundTripsSignalDecisionMetadata() {
    JobEntity job = job(payload("com.example.SignalJob", "run"));
    job.setSignalKey("approval");
    job.setSignalPayload("{\"outcome\":\"REJECTED\"}");
    job.setSignalPayloadType("DECISION");
    job.setSignalOutcome("REJECTED");
    job.setSignalRejectionReason("policy denied");
    job.setSignalDeliveredBy("admin");
    job.setSignalDeliveredAt(Instant.parse("2026-01-01T00:01:00Z"));
    job.setSignalDeliveryId("delivery-id");

    JobEntity reloaded = DocumentMapper.toJobEntity(DocumentMapper.toDocument(job));

    assertEquals("approval", reloaded.getSignalKey());
    assertEquals("{\"outcome\":\"REJECTED\"}", reloaded.getSignalPayload());
    assertEquals("DECISION", reloaded.getSignalPayloadType());
    assertEquals("REJECTED", reloaded.getSignalOutcome());
    assertEquals("policy denied", reloaded.getSignalRejectionReason());
    assertEquals("admin", reloaded.getSignalDeliveredBy());
    assertEquals(Instant.parse("2026-01-01T00:01:00Z"), reloaded.getSignalDeliveredAt());
    assertEquals("delivery-id", reloaded.getSignalDeliveryId());
  }

  @Test
  void storesBatchProgressHookAsSharedJsonStringAndReadsLegacyDocumentShape() {
    JobPayload payload = payload("com.example.Progress", "tick");
    BatchEntity batch = new BatchEntity();
    batch.setId(UuidV7Factory.create());
    batch.setTotalItems(3);
    batch.setCompletedItems(1);
    batch.setFailedItems(0);
    batch.setCompletionProcessed(false);
    batch.setProgressHook(payload);

    Document doc = DocumentMapper.toDocument(batch);
    assertInstanceOf(String.class, doc.get("progress_hook"));
    assertEquals(payload, DocumentMapper.toBatchEntity(doc).getProgressHook());

    doc.put("progress_hook", legacyPayloadDocument(payload));
    assertEquals(payload, DocumentMapper.toBatchEntity(doc).getProgressHook());
  }

  @Test
  void roundTripsJobLogDocuments() {
    JobLogEntity logEntry =
        new JobLogEntity(
            UuidV7Factory.create(),
            Instant.parse("2026-01-01T00:00:00Z"),
            JobLogEntity.LogLevel.WARN,
            "retry scheduled",
            Map.of("jobType", "billing"));
    logEntry.setId(UuidV7Factory.create());

    JobLogEntity reloaded = DocumentMapper.toJobLogEntity(DocumentMapper.toDocument(logEntry));

    assertEquals(logEntry.getId(), reloaded.getId());
    assertEquals(logEntry.getJobId(), reloaded.getJobId());
    assertEquals(logEntry.getTs(), reloaded.getTs());
    assertEquals(logEntry.getLevel(), reloaded.getLevel());
    assertEquals(logEntry.getMessage(), reloaded.getMessage());
    assertEquals(logEntry.getMdc(), reloaded.getMdc());
  }

  @Test
  void roundTripsResourcePermitDocuments() {
    ResourcePermitEntity permit =
        ResourcePermitEntity.create("gpu", UuidV7Factory.create(), 0L, "node");
    permit.setId(UuidV7Factory.create());
    permit.setAcquiredAt(Instant.parse("2026-01-01T00:00:00Z"));

    ResourcePermitEntity reloaded =
        DocumentMapper.toResourcePermitEntity(DocumentMapper.toDocument(permit));

    assertEquals(permit.getId(), reloaded.getId());
    assertEquals(permit.getResourceName(), reloaded.getResourceName());
    assertEquals(permit.getJobId(), reloaded.getJobId());
    assertEquals(permit.getNodeId(), reloaded.getNodeId());
    assertEquals(permit.getAcquiredAt(), reloaded.getAcquiredAt());
  }

  private static RecurringJobDefinition recurringDefinition(RecurringMisfirePolicy misfirePolicy) {
    return recurringDefinition(misfirePolicy, null);
  }

  private static RecurringJobDefinition recurringDefinition(
      RecurringMisfirePolicy misfirePolicy, String executionTarget) {
    return new RecurringJobDefinition(
        UuidV7Factory.create(),
        "0 * * * * ?",
        "UTC",
        Instant.parse("2026-01-01T01:00:00Z"),
        false,
        null,
        JobPriority.NORMAL.persistedCode(),
        0,
        BackoffPolicy.NONE,
        0,
        0,
        payload("com.example.RecurringJob", "run"),
        null,
        null,
        "recurring-mapper-test",
        null,
        executionTarget,
        Instant.parse("2026-01-01T00:00:00Z"),
        null,
        false,
        misfirePolicy,
        RecurringOverlapPolicy.ALLOW);
  }

  @Test
  void roundTripsTheStoredClaimOwnerWithoutStrippingIt() {
    String storedOwner = "legacy-owner ";
    Document doc = DocumentMapper.toDocument(job(null));
    doc.put("picked_by", storedOwner);
    JobEntity reloaded = DocumentMapper.toJobEntity(doc);
    assertEquals(storedOwner, reloaded.getPickedBy());
    assertEquals(storedOwner, DocumentMapper.toDocument(reloaded).getString("picked_by"));
  }

  @Test
  void claimSequenceDefaultsToZeroAndSurvivesDocumentRoundTrip() {
    JobEntity job = job(null);
    Document legacy = DocumentMapper.toDocument(job);
    legacy.remove("claim_seq");
    assertEquals(0L, DocumentMapper.toJobEntity(legacy).getClaimSeq().longValue());
    assertEquals(0L, DocumentMapper.toJobClaimDto(legacy).claimSeq());
    job.setClaimSeq(37L);
    Document current = DocumentMapper.toDocument(job);
    assertEquals(37L, DocumentMapper.toJobEntity(current).getClaimSeq().longValue());
    assertEquals(37L, DocumentMapper.toJobClaimDto(current).claimSeq());
  }
}
