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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Base64;
import org.junit.jupiter.api.Test;
import run.ratchet.api.exception.PayloadDecryptionException;
import run.ratchet.api.exception.UnsupportedEnvelopeVersionException;
import run.ratchet.store.util.EncryptionEnvelope.Frame;

class EncryptionEnvelopeTest {

  private static final byte[] BODY = "nonce||ct||tag".getBytes(UTF_8);

  @Test
  void newerEnvelopeReportsOnlyUnsupportedVersions() {
    String newer =
        EncryptionEnvelope.MARKER
            + Base64.getUrlEncoder().withoutPadding().encodeToString(new byte[] {2, 0, 0, 0, 0});
    byte[] header = EncryptionEnvelope.canonicalHeader("AES-256-GCM", "key-1", new byte[0]);

    assertEquals(2, EncryptionEnvelope.newerEnvelope(newer).version());
    assertNull(EncryptionEnvelope.newerEnvelope(EncryptionEnvelope.encode(header, BODY)));
    assertNull(EncryptionEnvelope.newerEnvelope("plain"));
    assertNull(EncryptionEnvelope.newerEnvelope(EncryptionEnvelope.MARKER + "!"));
    assertNull(EncryptionEnvelope.newerEnvelope(null));
  }

  @Test
  void encode_thenDecode_roundTripsAllFields() {
    byte[] header = EncryptionEnvelope.canonicalHeader("AES-256-GCM", "key-1", new byte[0]);
    String stored = EncryptionEnvelope.encode(header, BODY);

    Frame frame = EncryptionEnvelope.decode(stored);

    assertEquals("AES-256-GCM", frame.algorithmId());
    assertEquals("key-1", frame.keyId());
    assertArrayEquals(new byte[0], frame.wrappedKey());
    assertArrayEquals(BODY, frame.body());
  }

  @Test
  void decodedCanonicalHeader_matchesTheBuilder_soAadReconstructsIdentically() {
    byte[] header = EncryptionEnvelope.canonicalHeader("AES-256-GCM", "key-1", new byte[0]);
    String stored = EncryptionEnvelope.encode(header, BODY);

    Frame frame = EncryptionEnvelope.decode(stored);

    // The header bytes recovered on read must be byte-identical to what was fed to AAD on write.
    assertArrayEquals(header, frame.canonicalHeader());
  }

  @Test
  void reservedWrappedKeyField_roundTrips() {
    byte[] wrapped = "wrapped-dek-blob".getBytes(UTF_8);
    byte[] header = EncryptionEnvelope.canonicalHeader("AES-256-GCM", "kms-key", wrapped);
    String stored = EncryptionEnvelope.encode(header, BODY);

    Frame frame = EncryptionEnvelope.decode(stored);

    assertArrayEquals(wrapped, frame.wrappedKey());
    assertArrayEquals(BODY, frame.body());
  }

  @Test
  void isFramed_recognizesMarkerOnly() {
    byte[] header = EncryptionEnvelope.canonicalHeader("A", "k", new byte[0]);
    assertTrue(EncryptionEnvelope.isFramed(EncryptionEnvelope.encode(header, BODY)));
    assertFalse(EncryptionEnvelope.isFramed("{\"args\":[1]}"));
    assertFalse(EncryptionEnvelope.isFramed(null));
  }

  @Test
  void decode_legacyPlaintext_returnsNull() {
    // Unframed values are legacy plaintext and pass through untouched (coexistence during rollout).
    assertNull(EncryptionEnvelope.decode("{\"args\":[1,2,3]}"));
    assertNull(EncryptionEnvelope.decode("rcph:2:old-spike-value"));
    assertNull(EncryptionEnvelope.decode(null));
  }

  @Test
  void decode_markerWithInvalidBase64_isPoison() {
    assertThrows(
        PayloadDecryptionException.class,
        () -> EncryptionEnvelope.decode(EncryptionEnvelope.MARKER + "not valid base64 !!!"));
  }

  @Test
  void decode_frameTruncatedInsideHeader_isPoison() {
    // Cut into the header so a declared field length overruns the buffer: keep only the version
    // byte plus two bytes of the 4-byte algorithm-id length, so reading that length underflows.
    // (Truncating only the body is NOT an envelope error — the engine's AEAD tag catches that.)
    byte[] header = EncryptionEnvelope.canonicalHeader("AES-256-GCM", "key-1", new byte[0]);
    String truncated =
        EncryptionEnvelope.MARKER
            + Base64.getUrlEncoder().withoutPadding().encodeToString(Arrays.copyOf(header, 3));

    assertThrows(PayloadDecryptionException.class, () -> EncryptionEnvelope.decode(truncated));
  }

  @Test
  void decode_futureVersion_isUpgradePendingNotPoison() {
    // A frame written by a newer Ratchet (version byte beyond MAX_READABLE_VERSION). The
    // version-independent marker means it is still DETECTED as a frame and fails closed here —
    // never mistaken for plaintext — but as upgrade-pending (release + retry), not poison (DLQ).
    String futureVersion =
        EncryptionEnvelope.MARKER
            + Base64.getUrlEncoder().withoutPadding().encodeToString(new byte[] {0x09});

    assertTrue(EncryptionEnvelope.isFramed(futureVersion));
    UnsupportedEnvelopeVersionException ex =
        assertThrows(
            UnsupportedEnvelopeVersionException.class,
            () -> EncryptionEnvelope.decode(futureVersion));
    assertEquals(9, ex.version());
    assertEquals(EncryptionEnvelope.MAX_READABLE_VERSION, ex.maxSupportedVersion());
  }

  @Test
  void decode_highVersion_isUpgradePendingNotPoison() {
    // A version byte in the upper half of the space (0xC8 = 200) must read unsigned. A signed read
    // would sign-extend it to a negative int and route it to the corrupt-frame (poison) branch
    // instead of upgrade-pending.
    String highVersion =
        EncryptionEnvelope.MARKER
            + Base64.getUrlEncoder().withoutPadding().encodeToString(new byte[] {(byte) 0xC8});

    UnsupportedEnvelopeVersionException ex =
        assertThrows(
            UnsupportedEnvelopeVersionException.class,
            () -> EncryptionEnvelope.decode(highVersion));
    assertEquals(200, ex.version());
    assertEquals(EncryptionEnvelope.MAX_READABLE_VERSION, ex.maxSupportedVersion());
  }

  @Test
  void decode_invalidVersionZero_isPoison() {
    // A zero/negative version byte is not a future version — it is a corrupt frame.
    String zeroVersion =
        EncryptionEnvelope.MARKER
            + Base64.getUrlEncoder().withoutPadding().encodeToString(new byte[] {0x00});

    assertThrows(PayloadDecryptionException.class, () -> EncryptionEnvelope.decode(zeroVersion));
  }

  @Test
  void decode_oversizedWrappedKeyLength_isPoison() {
    // A header that declares a wrapped-key length beyond the cap must fail closed before
    // allocating.
    byte[] full =
        ByteBuffer.allocate(1 + 4 + 1 + 4 + 1 + 4)
            .put(EncryptionEnvelope.VERSION)
            .putInt(1)
            .put((byte) 'A') // algorithmId "A"
            .putInt(1)
            .put((byte) 'k') // keyId "k"
            .putInt(Integer.MAX_VALUE) // wrappedKey length far beyond the cap
            .array();
    String stored =
        EncryptionEnvelope.MARKER + Base64.getUrlEncoder().withoutPadding().encodeToString(full);

    assertThrows(PayloadDecryptionException.class, () -> EncryptionEnvelope.decode(stored));
  }
}
