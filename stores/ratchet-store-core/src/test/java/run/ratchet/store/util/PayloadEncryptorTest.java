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
package run.ratchet.store.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import javax.crypto.spec.SecretKeySpec;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import run.ratchet.api.exception.PayloadDecryptionException;
import run.ratchet.api.exception.UnsupportedEnvelopeVersionException;
import run.ratchet.spi.EncryptionKey;
import run.ratchet.spi.KeyProvider;
import run.ratchet.spi.ProtectedSurface;
import run.ratchet.store.converter.EncryptionHolder;
import run.ratchet.store.converter.JobPayloadConverter;
import run.ratchet.store.entity.JobLogEntity;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.testsupport.AesGcmTestEngine;
import run.ratchet.store.testsupport.StaticKeyProvider;

class PayloadEncryptorTest {

  private static final UUID JOB = UUID.fromString("00000000-0000-0000-0000-0000000000aa");
  private final EncryptionTarget args =
      EncryptionTarget.rowBound(ProtectedSurface.PAYLOAD_ARGS, JOB);
  private final EncryptionTarget params =
      EncryptionTarget.rowBound(ProtectedSurface.PARAM_VALUE, JOB);
  private final EncryptionTarget result = EncryptionTarget.rowBound(ProtectedSurface.RESULT, JOB);

  @BeforeEach
  void enable() {
    // Engine installed so writeEngine/keyProvider resolve; each test passes the active flag
    // explicitly (the global/per-job decision lives in EncryptionHolder.encryptionActiveFor).
    EncryptionHolder.install(
        List.of(new AesGcmTestEngine()),
        AesGcmTestEngine.ALGORITHM_ID,
        new StaticKeyProvider(),
        false);
  }

  @AfterEach
  void reset() {
    EncryptionHolder.disable();
  }

  @Test
  void logFramesUseIndependentKeysAndBindBothIdsAndSurface() {
    var first = new StaticKeyProvider();
    var second = new StaticKeyProvider("second", new SecretKeySpec(new byte[32], "AES"));
    var keys =
        new KeyProvider() {
          int writes;

          @Override
          public EncryptionKey currentKey() {
            return writes++ == 0 ? first.currentKey() : second.currentKey();
          }

          @Override
          public EncryptionKey keyById(String id) {
            return "second".equals(id) ? second.currentKey() : first.keyById(id);
          }
        };
    EncryptionHolder.install(
        List.of(new AesGcmTestEngine()), AesGcmTestEngine.ALGORITHM_ID, keys, false);
    var line =
        new JobLogEntity(
            JOB, Instant.now(), JobLogEntity.LogLevel.INFO, "private", Map.of("trace", "secret"));
    var row = line.forStorage(true);
    assertEquals(2, keys.writes);
    assertEquals(StaticKeyProvider.KEY_ID, row.getMessageKeyId());
    assertEquals("second", row.getMdcKeyId());
    assertTrue(row.isEncryptedMessage());
    assertTrue(row.isEncryptedMdc());
    assertFalse(row.getMessage().contains("private"));
    assertFalse(row.getMdcJson().contains("secret"));
    assertEquals(line.getMessage(), row.plaintext().getMessage());
    assertEquals(line.getMdc(), row.plaintext().getMdc());
    var id = row.getId();
    for (var target :
        List.of(
            EncryptionTarget.log(ProtectedSurface.LOG_MESSAGE, UUID.randomUUID(), id),
            EncryptionTarget.log(ProtectedSurface.LOG_MESSAGE, JOB, UUID.randomUUID()),
            EncryptionTarget.log(ProtectedSurface.LOG_MDC, JOB, id))) {
      assertThrows(
          PayloadDecryptionException.class,
          () -> PayloadEncryptor.decryptValue(row.getMessage(), target));
    }
    assertThrows(
        PayloadDecryptionException.class,
        () ->
            PayloadEncryptor.decryptJsonColumn(
                row.getMdcJson(),
                EncryptionTarget.log(ProtectedSurface.LOG_MDC, JOB, UUID.randomUUID())));
  }

  @Test
  void plaintextLogsKeepReservedPrefixesAndNullContext() {
    var line = new JobLogEntity(JOB, Instant.now(), JobLogEntity.LogLevel.INFO, "rcph:e:legacy");
    var row = line.forStorage(false);
    assertEquals(line.getMessage(), row.plaintext().getMessage());
    assertNull(row.getMessageKeyId());
    assertNull(row.getMdcKeyId());
    assertNull(row.plaintext().getMdc());
    assertFalse(line.forStorage(true).isEncryptedMdc());
  }

  @Test
  void reservedPrefixesRoundTripWithoutInterpretingRestoredText() {
    for (String text :
        List.of("rcph:e:", "rcph:e:_w==", "rcph:p:", "rcph:p:rcph:p:x", "rcph:p:rcph:e:x")) {
      String json = "\"" + text + "\"";
      String map = "{\"key\":" + json + "}";
      for (boolean active : List.of(false, true)) {
        String bare = PayloadEncryptor.encryptValue(text, active, params);
        String column = PayloadEncryptor.encryptJsonColumn(json, active, result);
        String values = PayloadEncryptor.encryptParamMap(map, active, params);
        if (active) {
          assertTrue(EncryptionEnvelope.isFramed(bare));
          assertTrue(column.startsWith("\"rcph:e:"));
          assertTrue(values.startsWith("{\"key\":\"rcph:e:"));
        } else {
          assertEquals("rcph:p:" + text, bare);
          assertEquals("\"rcph:p:" + text + "\"", column);
          assertEquals("{\"key\":\"rcph:p:" + text + "\"}", values);
        }
        assertEquals(text, PayloadEncryptor.decryptValue(bare, params));
        String read = PayloadEncryptor.decryptJsonColumn(column, result);
        assertEquals(json, read);
        assertEquals(
            read,
            PayloadEncryptor.decryptJsonColumn(
                PayloadEncryptor.encryptJsonColumn(read, active, result), result));
        assertEquals(map, PayloadEncryptor.decryptParamMap(values, params));
      }
    }
  }

  @Test
  void inactiveWritesRecognizeJsonEscapesAndPreserveUnrelatedBytes() {
    String stored = PayloadEncryptor.encryptJsonColumn("  \"\\u0072cph:\\u0065:x\"", false, result);
    assertEquals("\"rcph:p:rcph:e:x\"", stored);
    assertEquals("\"rcph:e:x\"", PayloadEncryptor.decryptJsonColumn(stored, result));
    String map = " { \"rcph:e:key\" : \"ordinary\", \"other\" : null } ";
    assertEquals(map, PayloadEncryptor.encryptParamMap(map, false, params));
    assertEquals(map, PayloadEncryptor.decryptParamMap(map, params));
    for (String json :
        List.of(" \"ordinary\" ", " [\"rcph:e:x\"] ", "{ \"a\":\"rcph:p:x\" }", "42")) {
      assertEquals(json, PayloadEncryptor.encryptJsonColumn(json, false, result));
      assertEquals(json, PayloadEncryptor.decryptJsonColumn(json, result));
    }
    assertEquals(" rcph:e:x", PayloadEncryptor.encryptValue(" rcph:e:x", false, params));
  }

  @Test
  void groupedCountsMergeAliasesAndKeepNullAndCiphertextKeys() {
    var stored = new HashMap<String, Long>();
    stored.put(null, 1L);
    stored.put("x", 2L);
    stored.put("rcph:p:x", 3L);
    stored.put("rcph:e:_w==", 4L);

    var counts = PayloadEncryptor.unescapeParamCounts(stored);
    assertEquals(3, counts.size());
    assertEquals(1L, counts.get(null));
    assertEquals(5L, counts.get("x"));
    assertEquals(4L, counts.get("rcph:e:_w=="));
  }

  @Test
  void storedCiphertextStillFailsClosed() {
    String stored = PayloadEncryptor.encryptValue("secret", true, params);
    byte[] frame =
        Base64.getUrlDecoder().decode(stored.substring(EncryptionEnvelope.MARKER.length()));
    frame[0] = (byte) 0xff;
    String future = EncryptionEnvelope.MARKER + Base64.getUrlEncoder().encodeToString(frame);
    assertThrows(
        UnsupportedEnvelopeVersionException.class,
        () -> PayloadEncryptor.decryptValue(future, params));
    assertThrows(
        PayloadDecryptionException.class,
        () -> PayloadEncryptor.decryptJsonColumn("\"rcph:e:!\"", result));
  }

  @Test
  void encryptedArgsPreserveRuntimeSlotMetadata() {
    JobPayload payload =
        new JobPayload(
            "Target",
            "callback",
            "(Ljava/lang/String;Ljava/lang/Object;)V",
            true,
            Arrays.asList("secret", null),
            Arrays.asList(null, 0));
    JobPayloadConverter converter = new JobPayloadConverter();
    String json = converter.convertToDatabaseColumn(payload);
    String encrypted = PayloadEncryptor.encryptArgs(json, true, args);
    assertFalse(encrypted.contains("secret"));
    assertTrue(encrypted.contains("runtimeArgIndexes"));
    JobPayload restored =
        converter.convertToEntityAttribute(PayloadEncryptor.decryptArgs(encrypted, args));
    assertEquals(payload, restored);
  }

  @Test
  void args_roundTrip_leavingRoutingMetadataCleartext() {
    String payload =
        "{\"target\":\"com.acme.Pay\",\"method\":\"run\",\"args\":[\"4111-secret-pan\"]}";

    String stored = PayloadEncryptor.encryptArgs(payload, true, args);

    assertFalse(stored.contains("4111-secret-pan"), "args value must not be cleartext at rest");
    assertTrue(stored.contains("com.acme.Pay"), "target stays cleartext for the generated column");
    assertTrue(stored.contains("\"method\":\"run\""), "method stays cleartext");
    assertEquals(payload, PayloadEncryptor.decryptArgs(stored, args));
  }

  @Test
  void paramMap_encryptsValuesNotKeys_andRoundTrips() {
    String map = "{\"card\":\"super-secret-value\",\"region\":\"us\"}";

    String stored = PayloadEncryptor.encryptParamMap(map, true, params);

    assertFalse(stored.contains("super-secret-value"));
    assertTrue(stored.contains("\"card\":"), "keys stay cleartext");
    assertTrue(stored.contains("\"region\":"));
    assertEquals(map, PayloadEncryptor.decryptParamMap(stored, params));
  }

  @Test
  void singleValue_andJsonColumn_roundTrip() {
    String token = PayloadEncryptor.encryptValue("classified", true, result);
    assertTrue(EncryptionEnvelope.isFramed(token));
    assertEquals("classified", PayloadEncryptor.decryptValue(token, result));

    String column = PayloadEncryptor.encryptJsonColumn("{\"ok\":true}", true, result);
    assertFalse(column.contains("\"ok\""));
    assertEquals("{\"ok\":true}", PayloadEncryptor.decryptJsonColumn(column, result));
  }

  @Test
  void inactive_storesPlaintext() {
    String payload = "{\"target\":\"T\",\"method\":\"m\",\"args\":[\"x\"]}";
    assertEquals(payload, PayloadEncryptor.encryptArgs(payload, false, args));
    assertEquals("plain", PayloadEncryptor.encryptValue("plain", false, result));
  }

  @Test
  void legacyPlaintext_passesThroughOnDecrypt() {
    assertEquals("{\"args\":[1]}", PayloadEncryptor.decryptArgs("{\"args\":[1]}", args));
    assertEquals("bare", PayloadEncryptor.decryptValue("bare", result));
    assertEquals("{\"x\":\"y\"}", PayloadEncryptor.decryptParamMap("{\"x\":\"y\"}", params));
    assertNull(PayloadEncryptor.decryptValue(null, result));
  }

  @Test
  void tamperedCiphertext_isPoison() {
    String token = PayloadEncryptor.encryptValue("secret", true, result);
    // Flip a character inside the base64 body so the AEAD tag (or the framing) rejects it.
    int mid = token.length() - 5;
    char c = token.charAt(mid);
    String tampered = token.substring(0, mid) + (c == 'A' ? 'B' : 'A') + token.substring(mid + 1);

    assertThrows(
        PayloadDecryptionException.class, () -> PayloadEncryptor.decryptValue(tampered, result));
  }

  @Test
  void ciphertextRelocatedToAnotherJob_failsTheAadTag() {
    // A value encrypted for one job must not decrypt under another job's binding.
    String token = PayloadEncryptor.encryptValue("secret", true, result);
    EncryptionTarget otherJob =
        EncryptionTarget.rowBound(
            ProtectedSurface.RESULT, UUID.fromString("00000000-0000-0000-0000-0000000000bb"));

    assertThrows(
        PayloadDecryptionException.class, () -> PayloadEncryptor.decryptValue(token, otherJob));
  }

  @Test
  void ciphertextRelocatedToAnotherSurface_failsTheAadTag() {
    String token = PayloadEncryptor.encryptValue("secret", true, result);
    EncryptionTarget otherSurface = EncryptionTarget.rowBound(ProtectedSurface.PARAM_VALUE, JOB);

    assertThrows(
        PayloadDecryptionException.class, () -> PayloadEncryptor.decryptValue(token, otherSurface));
  }

  @Test
  void argsFlaggedButUnframed_detectsPlaintextArgsUnderASetFlag() {
    // An array, an object, or a string without the frame marker is plaintext the flag promised
    // would be ciphertext.
    assertTrue(PayloadEncryptor.argsFlaggedButUnframed("{\"args\":[\"x\"]}"));
    assertTrue(PayloadEncryptor.argsFlaggedButUnframed("{\"args\":{\"k\":1}}"));
    assertTrue(PayloadEncryptor.argsFlaggedButUnframed("{\"args\":\"plain\"}"));
  }

  @Test
  void argsFlaggedButUnframed_framedArgsAreNotFlagged() {
    String framed = PayloadEncryptor.encryptArgs("{\"args\":[\"secret\"]}", true, args);

    assertFalse(PayloadEncryptor.argsFlaggedButUnframed(framed));
  }

  @Test
  void argsFlaggedButUnframed_absentArgsOrMalformedInputIsNotAnAnomaly() {
    assertFalse(PayloadEncryptor.argsFlaggedButUnframed("{\"args\":null}"));
    assertFalse(PayloadEncryptor.argsFlaggedButUnframed("{\"target\":\"C\"}"));
    assertFalse(PayloadEncryptor.argsFlaggedButUnframed(null));
    assertFalse(PayloadEncryptor.argsFlaggedButUnframed(""));
    assertFalse(PayloadEncryptor.argsFlaggedButUnframed("not json"));
    assertFalse(PayloadEncryptor.argsFlaggedButUnframed("[1,2,3]"));
  }
}
