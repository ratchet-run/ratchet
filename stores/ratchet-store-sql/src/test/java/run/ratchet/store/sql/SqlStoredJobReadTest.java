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
package run.ratchet.store.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.StringJoiner;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.JobPriority;
import run.ratchet.api.exception.KeyNotFoundException;
import run.ratchet.api.exception.KeyProviderUnavailableException;
import run.ratchet.api.exception.PayloadDecryptionException;
import run.ratchet.spi.EncryptionContext;
import run.ratchet.spi.EncryptionKey;
import run.ratchet.spi.KeyProvider;
import run.ratchet.spi.PayloadEncryption;
import run.ratchet.spi.ProtectedSurface;
import run.ratchet.store.converter.EncryptionHolder;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.spi.StoredJob;
import run.ratchet.store.util.EncryptionEnvelope;
import run.ratchet.store.util.StoredDataFailure;

class SqlStoredJobReadTest {

  private static final UUID JOB_ID = UUID.fromString("019ae3d1-3f82-7e18-9f09-a9f000000031");
  private static final String NEWER_FRAME =
      EncryptionEnvelope.MARKER
          + Base64.getUrlEncoder().withoutPadding().encodeToString(new byte[] {2, 0, 0, 0, 0});
  private static final AbstractJobRowMapper MAPPER = new AbstractJobRowMapper("Test") {};
  private static final List<Integer> SURFACES =
      List.of(
          AbstractJobRowMapper.IDX_PAYLOAD,
          AbstractJobRowMapper.IDX_ON_SUCCESS,
          AbstractJobRowMapper.IDX_ON_FAILURE,
          AbstractJobRowMapper.IDX_PARAMS);

  @Test
  void newerEnvelopeAfterAnUnknownValueWaitsForAnUpgradedNode() {
    for (int column : SURFACES) {
      Object[] row = liveRow();
      row[AbstractJobRowMapper.IDX_BACKOFF_POLICY] = "FUTURE";
      put(row, column, NEWER_FRAME);
      assertEquals(StoredDataFailure.NEWER_ENVELOPE, failureOf(row), "column " + column);
    }
    Object[] row = liveRow();
    row[AbstractJobRowMapper.IDX_BACKOFF_POLICY] = "FUTURE";
    assertEquals(StoredDataFailure.UNREADABLE, failureOf(row));
  }

  @Test
  void removedKeyDecodedFirstOutranksANewerEnvelope() {
    installKeys();
    Object[] row = encryptedRow();
    put(row, AbstractJobRowMapper.IDX_PAYLOAD, frame(TestKeys.REMOVED));
    put(row, AbstractJobRowMapper.IDX_PARAMS, NEWER_FRAME);
    assertEquals(StoredDataFailure.UNREADABLE, failureOf(row));
  }

  @Test
  void removedKeyBehindAnUnknownValueOutranksANewerEnvelope() {
    for (int column : SURFACES) {
      installKeys();
      Object[] row = encryptedRow();
      row[AbstractJobRowMapper.IDX_BACKOFF_POLICY] = "FUTURE";
      put(row, column, frame(TestKeys.REMOVED));
      put(row, otherSurface(column), NEWER_FRAME);
      var cause = undecodable(row).cause();
      assertTrue(hasCause(cause, KeyNotFoundException.class), "column " + column);
      assertEquals(StoredDataFailure.UNREADABLE, StoredDataFailure.classify(cause));
      assertTrue(keepsFirstError(cause), "column " + column);
    }
  }

  @Test
  void keyServiceOutageBehindAnUnknownValueFailsTheRead() {
    for (int column : SURFACES) {
      TestKeys keys = installKeys();
      Object[] row = encryptedRow();
      row[AbstractJobRowMapper.IDX_BACKOFF_POLICY] = "FUTURE";
      put(row, column, frame(TestKeys.OFFLINE));
      put(row, otherSurface(column), NEWER_FRAME);
      var failure = assertThrows(RuntimeException.class, () -> read(row), "column " + column);
      assertSame(keys.outages.get(0), failure);
      assertTrue(keepsFirstError(failure), "column " + column);
    }
  }

  @Test
  void newerEnvelopeDecodedFirstDoesNotHideARemovedKey() {
    installKeys();
    Object[] newerFirst = encryptedRow();
    put(newerFirst, AbstractJobRowMapper.IDX_PAYLOAD, NEWER_FRAME);
    put(newerFirst, AbstractJobRowMapper.IDX_ON_SUCCESS, frame(TestKeys.REMOVED));
    assertEquals(StoredDataFailure.UNREADABLE, failureOf(newerFirst));
    Object[] removedFirst = encryptedRow();
    put(removedFirst, AbstractJobRowMapper.IDX_PAYLOAD, frame(TestKeys.REMOVED));
    put(removedFirst, AbstractJobRowMapper.IDX_ON_SUCCESS, NEWER_FRAME);
    assertEquals(StoredDataFailure.UNREADABLE, failureOf(removedFirst));
  }

  @Test
  void newerEnvelopeDecodedFirstDoesNotHideAKeyServiceOutage() {
    TestKeys keys = installKeys();
    Object[] row = encryptedRow();
    put(row, AbstractJobRowMapper.IDX_PAYLOAD, NEWER_FRAME);
    put(row, AbstractJobRowMapper.IDX_ON_FAILURE, frame(TestKeys.OFFLINE));
    var thrown = assertThrows(RuntimeException.class, () -> read(row));
    assertSame(keys.outages.get(0), thrown);
  }

  @Test
  void everyParameterValueCountsBehindAnUnknownValue() {
    installKeys();
    String removed = frame(TestKeys.REMOVED);
    String offline = frame(TestKeys.OFFLINE);
    assertParams(true, StoredDataFailure.UNREADABLE, NEWER_FRAME, removed);
    assertParams(true, StoredDataFailure.OUTAGE, NEWER_FRAME, offline);
    assertParams(true, StoredDataFailure.UNREADABLE, offline, removed);
  }

  @Test
  void everyParameterValueCountsBehindANewerEnvelope() {
    installKeys();
    assertParams(false, StoredDataFailure.UNREADABLE, NEWER_FRAME, frame(TestKeys.REMOVED));
    assertParams(false, StoredDataFailure.OUTAGE, NEWER_FRAME, frame(TestKeys.OFFLINE));
  }

  @Test
  void aPermanentFailureDecodedFirstMakesNoFurtherLookups() {
    String unknownEngine = frame("retired", TestKeys.REMOVED);
    for (String first : List.of(frame(TestKeys.REMOVED), unknownEngine)) {
      TestKeys keys = installKeys();
      assertEquals(StoredDataFailure.UNREADABLE, failureOf(everySurface(first)), first);
      assertEquals(first.equals(unknownEngine) ? 0 : 1, keys.lookups, first);
    }
  }

  @Test
  void anOutageDecodedFirstDoesNotHideARemovedKey() {
    TestKeys keys = installKeys();
    Object[] outageFirst = encryptedRow();
    put(outageFirst, AbstractJobRowMapper.IDX_PAYLOAD, frame(TestKeys.OFFLINE));
    put(outageFirst, AbstractJobRowMapper.IDX_ON_SUCCESS, frame(TestKeys.REMOVED));
    var cause = undecodable(outageFirst).cause();
    assertTrue(hasCause(cause, KeyNotFoundException.class));
    assertTrue(Arrays.asList(cause.getSuppressed()).contains(keys.outages.get(0)));
    Object[] removedFirst = encryptedRow();
    put(removedFirst, AbstractJobRowMapper.IDX_PAYLOAD, frame(TestKeys.REMOVED));
    put(removedFirst, AbstractJobRowMapper.IDX_ON_SUCCESS, frame(TestKeys.OFFLINE));
    assertEquals(StoredDataFailure.UNREADABLE, failureOf(removedFirst));
  }

  @Test
  void anOutageDecodedFirstIsThrownWhenNothingRanksWorse() {
    TestKeys keys = installKeys();
    Object[] row = encryptedRow();
    put(row, AbstractJobRowMapper.IDX_PAYLOAD, frame(TestKeys.OFFLINE));
    put(row, AbstractJobRowMapper.IDX_ON_SUCCESS, NEWER_FRAME);
    var thrown = assertThrows(RuntimeException.class, () -> read(row));
    assertSame(keys.outages.get(0), thrown);
  }

  @Test
  void anOutageDecodedFirstLooksUpEachProtectedValueOnceMore() {
    TestKeys keys = installKeys();
    Object[] row = encryptedRow();
    put(row, AbstractJobRowMapper.IDX_PAYLOAD, frame(TestKeys.OFFLINE));
    put(row, AbstractJobRowMapper.IDX_ON_SUCCESS, frame("gone-success"));
    put(row, AbstractJobRowMapper.IDX_ON_FAILURE, frame("gone-failure"));
    row[AbstractJobRowMapper.IDX_PARAMS] = params(frame("gone-p0"), frame("gone-p1"));
    assertEquals(StoredDataFailure.UNREADABLE, failureOf(row));
    assertEquals(
        List.of("gone-failure", "gone-p0", "gone-p1", "gone-success", "offline", "offline"),
        keys.requested.stream().sorted().toList());
  }

  @Test
  void traceContextDropsAValueThatIsNull() {
    Object[] row = liveRow();
    row[AbstractJobRowMapper.IDX_TRACE_CONTEXT] =
        """
        {"traceparent":"00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01","tracestate":null}
        """;
    var job = assertInstanceOf(StoredJob.Decoded.class, read(row)).job();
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
    Object[] row = encryptedRow();
    put(row, AbstractJobRowMapper.IDX_PAYLOAD, sealed(ProtectedSurface.PAYLOAD_ARGS));
    put(row, AbstractJobRowMapper.IDX_ON_SUCCESS, sealed(ProtectedSurface.ON_SUCCESS_PAYLOAD));
    put(row, AbstractJobRowMapper.IDX_ON_FAILURE, sealed(ProtectedSurface.ON_FAILURE_PAYLOAD));
    put(row, AbstractJobRowMapper.IDX_PARAMS, sealed(ProtectedSurface.PARAM_VALUE));
    assertInstanceOf(StoredJob.Decoded.class, read(row));
    assertEquals(4, keys.lookups);
    keys.lookups = 0;
    put(row, AbstractJobRowMapper.IDX_PAYLOAD, NEWER_FRAME);
    assertEquals(StoredDataFailure.NEWER_ENVELOPE, failureOf(row));
    assertEquals(3, keys.lookups);
  }

  @Test
  void unknownJobTypeOrStatusStillFailsTheRead() {
    for (int column :
        List.of(AbstractJobRowMapper.IDX_JOB_TYPE, AbstractJobRowMapper.IDX_Q_STATUS)) {
      for (String frame : List.of(NEWER_FRAME, frame(TestKeys.REMOVED))) {
        installKeys();
        Object[] row = encryptedRow();
        row[column] = "FUTURE";
        put(row, AbstractJobRowMapper.IDX_PAYLOAD, frame);
        assertThrows(RuntimeException.class, () -> read(row), "column " + column);
      }
    }
  }

  @AfterEach
  void disableEncryption() {
    EncryptionHolder.disable();
  }

  private static void assertParams(
      boolean unknownValue, StoredDataFailure expected, String first, String second) {
    for (List<String> values : List.of(List.of(first, second), List.of(second, first))) {
      Object[] row = encryptedRow();
      if (unknownValue) row[AbstractJobRowMapper.IDX_BACKOFF_POLICY] = "FUTURE";
      row[AbstractJobRowMapper.IDX_PARAMS] = params(values.get(0), values.get(1));
      assertVerdict(expected, row, values.toString());
    }
  }

  /** Puts {@code first} in the payload and a removed-key frame in every other protected field. */
  private static Object[] everySurface(String first) {
    Object[] row = encryptedRow();
    put(row, AbstractJobRowMapper.IDX_PAYLOAD, first);
    for (int column : SURFACES.subList(1, SURFACES.size())) {
      put(row, column, frame(TestKeys.REMOVED));
    }
    return row;
  }

  private static TestKeys installKeys() {
    TestKeys keys = new TestKeys();
    EncryptionHolder.install(List.of(new TestEngine()), TestEngine.ID, keys, false);
    return keys;
  }

  private static String frame(String keyId) {
    return frame(TestEngine.ID, keyId);
  }

  private static String frame(String algorithmId, String keyId) {
    return EncryptionEnvelope.encode(
        EncryptionEnvelope.canonicalHeader(algorithmId, keyId, new byte[0]), new byte[] {1});
  }

  /** A frame under the working key that decrypts only for this job and {@code surface}. */
  private static String sealed(ProtectedSurface surface) {
    return EncryptionEnvelope.encode(
        EncryptionEnvelope.canonicalHeader(TestEngine.ID, TestKeys.GOOD, new byte[0]),
        new byte[] {(byte) surface.ordinal()});
  }

  private static void put(Object[] row, int column, String frame) {
    row[column] = column == AbstractJobRowMapper.IDX_PARAMS ? params(frame) : args(frame);
  }

  private static int otherSurface(int column) {
    return column == AbstractJobRowMapper.IDX_PARAMS
        ? AbstractJobRowMapper.IDX_PAYLOAD
        : AbstractJobRowMapper.IDX_PARAMS;
  }

  private static String args(String frame) {
    return """
        {"target":"example.Job","method":"run","methodDescriptor":"()V","isStatic":true,"args":"%s"}
        """
        .formatted(frame);
  }

  private static String params(String... values) {
    var json = new StringJoiner(",", "{", "}");
    for (int i = 0; i < values.length; i++) {
      json.add("\"p%d\":\"%s\"".formatted(i, values[i]));
    }
    return json.toString();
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
  private static void assertVerdict(StoredDataFailure expected, Object[] row, String message) {
    if (expected == StoredDataFailure.OUTAGE) {
      var thrown = assertThrows(RuntimeException.class, () -> read(row), message);
      assertEquals(expected, StoredDataFailure.classify(thrown), message);
    } else {
      assertEquals(expected, failureOf(row), message);
    }
  }

  private static StoredDataFailure failureOf(Object[] row) {
    return StoredDataFailure.classify(undecodable(row).cause());
  }

  private static StoredJob.Undecodable undecodable(Object[] row) {
    var stored = assertInstanceOf(StoredJob.Undecodable.class, read(row));
    assertEquals(JOB_ID, stored.metadata().getId());
    return stored;
  }

  private static StoredJob read(Object[] row) {
    return SqlJobReadOperations.readStoredJob(row, MAPPER::hydrateRow).storedJob();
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
      if (OFFLINE.equals(keyId)) {
        var outage = new KeyProviderUnavailableException("key service down");
        outages.add(outage);
        throw outage;
      }
      throw new KeyNotFoundException(keyId);
    }
  }

  private static Object[] encryptedRow() {
    Object[] row = liveRow();
    row[AbstractJobRowMapper.IDX_ENCRYPTED_PAYLOAD] = true;
    return row;
  }

  private static Object[] liveRow() {
    Object[] row = new Object[AbstractJobRowMapper.HYDRATION_COL_COUNT];
    Instant now = Instant.parse("2026-05-12T14:30:00Z");
    row[AbstractJobRowMapper.IDX_JOB_ID] = JOB_ID;
    row[AbstractJobRowMapper.IDX_JOB_TYPE] = JobExecutionType.SINGLE.name();
    row[AbstractJobRowMapper.IDX_PRIORITY] = JobPriority.NORMAL.persistedCode();
    row[AbstractJobRowMapper.IDX_MAX_RETRIES] = 3;
    row[AbstractJobRowMapper.IDX_BACKOFF_POLICY] = BackoffPolicy.NONE.name();
    row[AbstractJobRowMapper.IDX_BACKOFF_PARAM_MS] = 0;
    row[AbstractJobRowMapper.IDX_TIMEOUT_SEC] = 60;
    row[AbstractJobRowMapper.IDX_TARGET_CLASS] = "example.Job";
    row[AbstractJobRowMapper.IDX_METHOD_NAME] = "run";
    row[AbstractJobRowMapper.IDX_CREATED_AT] = now;
    row[AbstractJobRowMapper.IDX_Q_STATUS] = "PENDING";
    row[AbstractJobRowMapper.IDX_Q_SCHEDULED_TIME] = now;
    row[AbstractJobRowMapper.IDX_Q_ATTEMPTS] = 0;
    row[AbstractJobRowMapper.IDX_Q_VERSION] = 0;
    row[AbstractJobRowMapper.IDX_Q_UPDATED_AT] = now;
    row[AbstractJobRowMapper.IDX_Q_CLAIM_SEQ] = 0L;
    row[AbstractJobRowMapper.IDX_ROW_VERSION] = 0;
    return row;
  }
}
