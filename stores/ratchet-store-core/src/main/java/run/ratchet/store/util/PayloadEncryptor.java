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

import jakarta.json.JsonObject;
import jakarta.json.JsonObjectBuilder;
import jakarta.json.JsonReader;
import jakarta.json.JsonString;
import jakarta.json.JsonValue;
import jakarta.json.stream.JsonParsingException;
import java.io.StringReader;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.UnaryOperator;
import run.ratchet.spi.EncryptionContext;
import run.ratchet.spi.EncryptionKey;
import run.ratchet.spi.KeyProvider;
import run.ratchet.spi.PayloadEncryption;
import run.ratchet.spi.WrappedKeyProvider;
import run.ratchet.store.converter.EncryptionHolder;

/**
 * Applies the active {@link PayloadEncryption} engine to sensitive payload values, keeping the
 * surrounding JSON envelope valid. Modeled on {@link PayloadMasker}: it walks serialized JSON with
 * JSON-P and transforms selected leaves rather than whole columns, so structural routing metadata
 * ({@code target}, {@code method}) stays in cleartext and the indexed generated columns derived
 * from it keep working.
 *
 * <p><b>Framing and binding.</b> This class — not the engine — owns the {@link EncryptionEnvelope}
 * and the {@link EncryptionAad} computation. Each protected leaf is encrypted under the active
 * engine and key, wrapped in a versioned {@code rcph:e:} frame, and bound to its {@link
 * EncryptionTarget} so a ciphertext lifted into another row, surface, or signal fails the AEAD tag.
 * On read, {@code rcph:e:} always commits the stored value to decryption. Otherwise exactly one
 * {@code rcph:p:} prefix is removed. Decrypted text is never unescaped.
 *
 * <p><b>The gate.</b> Every write-side method takes an {@code active} flag — the caller's single
 * decision, computed once via {@link EncryptionHolder#encryptionActiveFor(boolean)} so the same
 * value drives both the encryption and the row's {@code encrypted_payload}/{@code
 * encryption_key_id} columns. Inactive writes preserve the input bytes unless a bare value,
 * top-level JSON string or parameter value starts with either reserved prefix. Such strings get one
 * leading {@code rcph:p:} escape.
 */
public final class PayloadEncryptor {

  private static final String ARGS = "args";
  private static final byte[] NO_WRAPPED_KEY = new byte[0];

  private PayloadEncryptor() {}

  // ---- Single values (signal payload in TEXT; an individual parameter value) ----

  /** Encrypts a bare value or escapes a reserved prefix when encryption is inactive. */
  public static String encryptValue(String value, boolean active, EncryptionTarget target) {
    if (value == null) {
      return null;
    }
    return active ? encryptToFrame(value.getBytes(UTF_8), target) : escapePlain(value);
  }

  private static String escapePlain(String value) {
    return EncryptionEnvelope.isFramed(value) || value.startsWith(EncryptionEnvelope.PLAIN_MARKER)
        ? EncryptionEnvelope.PLAIN_MARKER + value
        : value;
  }

  private static String unescapePlain(String value) {
    return value != null && value.startsWith(EncryptionEnvelope.PLAIN_MARKER)
        ? value.substring(EncryptionEnvelope.PLAIN_MARKER.length())
        : value;
  }

  /** Reverses {@link #encryptValue} without interpreting the restored text again. */
  public static String decryptValue(String value, EncryptionTarget target) {
    EncryptionEnvelope.Frame frame = EncryptionEnvelope.decode(value);
    return frame == null ? unescapePlain(value) : new String(decryptFrame(frame, target), UTF_8);
  }

  // ---- Whole JSON/JSONB column (job result) ----

  /**
   * Encrypts a whole serialized JSON document into a valid-JSON envelope: a single JSON string
   * literal wrapping the frame. Inactive writes escape only top-level strings.
   */
  public static String encryptJsonColumn(String json, boolean active, EncryptionTarget target) {
    if (json == null || json.isEmpty()) {
      return json;
    }
    if (!active) {
      String raw = markerCandidate(json);
      return raw == null ? json : replaceString(json, raw, escapePlain(raw));
    }
    return encryptJsonColumnWithKey(json, target).frame();
  }

  /** Encrypts a whole JSON document as one JSON string and names the key that it used. */
  public static EncryptedValue encryptJsonColumnWithKey(String json, EncryptionTarget target) {
    EncryptedValue value = encryptWithKey(json.getBytes(UTF_8), target);
    return new EncryptedValue(
        JsonProviderHolder.provider().createValue(value.frame()).toString(), value.keyId());
  }

  /** Decrypts a framed document or removes one escape from a plain JSON string. */
  public static String decryptJsonColumn(String stored, EncryptionTarget target) {
    String raw = markerCandidate(stored);
    if (raw == null) {
      return stored;
    }
    EncryptionEnvelope.Frame frame = EncryptionEnvelope.decode(raw);
    return frame == null
        ? replaceString(stored, raw, unescapePlain(raw))
        : new String(decryptFrame(frame, target), UTF_8);
  }

  private static String markerCandidate(String json) {
    if (json == null) {
      return null;
    }
    String trimmed = json.stripLeading();
    // Both markers begin with r, which may itself be a JSON Unicode escape.
    if (!trimmed.startsWith("\"r") && !trimmed.startsWith("\"\\")) {
      return null;
    }
    return tryParse(json) instanceof JsonString string ? string.getString() : null;
  }

  private static String replaceString(String json, String raw, String transformed) {
    return raw.equals(transformed)
        ? json
        : JsonProviderHolder.provider().createValue(transformed).toString();
  }

  // ---- Job payload (encrypt the args sub-tree; leave routing metadata cleartext) ----

  /**
   * Encrypts the {@code args} sub-tree of a serialized payload, leaving {@code target}, {@code
   * method}, {@code methodDescriptor}, and {@code isStatic} in cleartext so the generated columns
   * derived from them keep working. Returns the input unchanged when encryption is not active for
   * the owning job or the payload carries no arguments.
   */
  public static String encryptArgs(String payloadJson, boolean active, EncryptionTarget target) {
    if (payloadJson == null || payloadJson.isEmpty() || !active) {
      return payloadJson;
    }
    try (JsonReader reader =
        JsonProviderHolder.provider().createReader(new StringReader(payloadJson))) {
      JsonValue root = reader.readValue();
      if (root.getValueType() != JsonValue.ValueType.OBJECT) {
        return payloadJson;
      }
      JsonObject object = root.asJsonObject();
      JsonValue args = object.get(ARGS);
      if (args == null || args.getValueType() == JsonValue.ValueType.NULL) {
        return payloadJson;
      }
      String token = encryptToFrame(args.toString().getBytes(UTF_8), target);
      return replaceArgs(object, JsonProviderHolder.provider().createValue(token));
    }
  }

  /**
   * Reports whether a row whose {@code encrypted_payload} flag is set nonetheless stored an
   * unframed {@code args} subtree — a write-time integrity anomaly (a plaintext downgrade, a node
   * without the engine active, or a bug). Returns {@code false} for a payload that legitimately
   * carries no {@code args} to protect. Marker-driven and allocation-light: it parses the envelope
   * JSON but never decrypts.
   *
   * <p><b>Scope: systemic downgrade only.</b> The {@code args} subtree is the probe for a
   * <em>systemic</em> downgrade — a node without the engine active, a flipped global switch, or a
   * write-path bug on the shared gate — because every protected surface on a row resolves the same
   * per-row {@code active} decision ({@link EncryptionHolder#encryptionActiveFor(boolean)}), and
   * {@code args} is present on every job row. It does <em>not</em> detect a
   * <em>partial-surface</em> downgrade where {@code args} is framed but {@code job_result}, a
   * parameter value, or a signal payload was stored as plaintext: those surfaces are decrypted
   * marker-driven on read but are not independently integrity-probed. That gap is bounded by the
   * single-gate design (a per-surface divergence requires a surface computing {@code active}
   * differently from the row flag, not a routine misconfiguration); widening the probe to those
   * surfaces is tracked as future work. See {@link run.ratchet.store.util.EncryptionIntegrity}.
   */
  public static boolean argsFlaggedButUnframed(String payloadJson) {
    if (payloadJson == null || payloadJson.isEmpty()) {
      return false;
    }
    JsonValue root = tryParse(payloadJson);
    if (root == null || root.getValueType() != JsonValue.ValueType.OBJECT) {
      return false;
    }
    JsonValue args = root.asJsonObject().get(ARGS);
    if (args == null || args.getValueType() == JsonValue.ValueType.NULL) {
      return false;
    }
    // Encrypted args are a single framed string; anything else under a set flag (an array/object,
    // or
    // a string without the frame marker) is plaintext the flag promised would be ciphertext.
    return args.getValueType() != JsonValue.ValueType.STRING
        || !EncryptionEnvelope.isFramed(((JsonString) args).getString());
  }

  /** Reverses {@link #encryptArgs}, restoring the {@code args} value in place. */
  public static String decryptArgs(String payloadJson, EncryptionTarget target) {
    if (payloadJson == null || payloadJson.isEmpty()) {
      return payloadJson;
    }
    JsonValue root = tryParse(payloadJson);
    if (root == null || root.getValueType() != JsonValue.ValueType.OBJECT) {
      return payloadJson;
    }
    JsonObject object = root.asJsonObject();
    JsonValue args = object.get(ARGS);
    if (args == null || args.getValueType() != JsonValue.ValueType.STRING) {
      return payloadJson;
    }
    EncryptionEnvelope.Frame frame = EncryptionEnvelope.decode(((JsonString) args).getString());
    if (frame == null) {
      return payloadJson;
    }
    JsonValue restored = parse(new String(decryptFrame(frame, target), UTF_8));
    return replaceArgs(object, restored);
  }

  // ---- Parameter map (a JSON object of string values; encrypt each value) ----

  /** Encrypts or escapes each string value, preserving the original JSON if nothing changes. */
  public static String encryptParamMap(String mapJson, boolean active, EncryptionTarget target) {
    return rebuildMap(mapJson, value -> encryptValue(value, active, target));
  }

  /** Reverses {@link #encryptParamMap}, leaving keys untouched. */
  public static String decryptParamMap(String mapJson, EncryptionTarget target) {
    return rebuildMap(mapJson, value -> decryptValue(value, target));
  }

  /**
   * Decrypts each stored parameter value on its own, as {@link #decryptParamMap} does, and returns
   * every failure in map order instead of stopping at the first.
   */
  public static List<RuntimeException> paramValueFailures(String mapJson, EncryptionTarget target) {
    List<RuntimeException> failures = new ArrayList<>();
    rebuildMap(
        mapJson,
        value -> {
          try {
            decryptValue(value, target);
          } catch (RuntimeException failure) {
            failures.add(failure);
          }
          return value;
        });
    return failures;
  }

  /** Restores plain parameter keys after grouping stored values, leaving ciphertext opaque. */
  public static Map<String, Long> unescapeParamCounts(Map<String, Long> stored) {
    Map<String, Long> counts = new LinkedHashMap<>();
    stored.forEach((key, count) -> counts.merge(unescapePlain(key), count, Long::sum));
    return counts;
  }

  // ---- Internals ----

  private static String encryptToFrame(byte[] plaintext, EncryptionTarget target) {
    return encryptWithKey(plaintext, target).frame();
  }

  /** The key id comes from the same key as the frame, even during rotation. */
  public record EncryptedValue(String frame, String keyId) {}

  public static EncryptedValue encryptWithKey(byte[] plaintext, EncryptionTarget target) {
    PayloadEncryption engine = EncryptionHolder.writeEngine();
    KeyProvider provider = EncryptionHolder.keyProvider();
    EncryptionKey key;
    byte[] wrappedKey;
    if (provider instanceof WrappedKeyProvider wrappingProvider) {
      // Envelope encryption: a fresh DEK encrypts the value and its wrapped form is persisted in
      // the
      // (authenticated) envelope wrapped-key field so a later read can recover the DEK.
      WrappedKeyProvider.WrappedKey wrapped = wrappingProvider.currentWrappedKey();
      key = wrapped.key();
      wrappedKey = wrapped.wrapped();
    } else {
      key = provider.currentKey();
      wrappedKey = NO_WRAPPED_KEY;
    }
    byte[] header =
        EncryptionEnvelope.canonicalHeader(engine.algorithmId(), key.keyId(), wrappedKey);
    byte[] aad = EncryptionAad.compute(header, target.surface(), target.binding());
    byte[] body =
        engine.encrypt(
            plaintext, new EncryptionContext(target.surface(), target.jobId(), key, aad));
    return new EncryptedValue(EncryptionEnvelope.encode(header, body), key.keyId());
  }

  private static byte[] decryptFrame(EncryptionEnvelope.Frame frame, EncryptionTarget target) {
    // engine() throws PayloadDecryptionException for an unknown/uninstalled algorithm (poison),
    // which also covers a node that holds ciphertext but has no engine configured.
    PayloadEncryption engine = EncryptionHolder.engine(frame.algorithmId());
    KeyProvider provider = EncryptionHolder.keyProvider();
    EncryptionKey key;
    if (frame.wrappedKey().length > 0 && provider instanceof WrappedKeyProvider wrappingProvider) {
      // The value was written under envelope encryption: recover the DEK by unwrapping under the
      // master key named by keyId. A wrapped value cannot be resolved by id alone.
      key = wrappingProvider.unwrapKey(frame.keyId(), frame.wrappedKey());
    } else {
      key = provider.keyById(frame.keyId());
    }
    byte[] aad = EncryptionAad.compute(frame.canonicalHeader(), target.surface(), target.binding());
    return engine.decrypt(
        frame.body(), new EncryptionContext(target.surface(), target.jobId(), key, aad));
  }

  private static String replaceArgs(JsonObject object, JsonValue newArgs) {
    JsonObjectBuilder builder = JsonProviderHolder.provider().createObjectBuilder();
    for (var entry : object.entrySet()) {
      builder.add(entry.getKey(), ARGS.equals(entry.getKey()) ? newArgs : entry.getValue());
    }
    return builder.build().toString();
  }

  private static String rebuildMap(String mapJson, UnaryOperator<String> transform) {
    if (mapJson == null || mapJson.isEmpty()) {
      return mapJson;
    }
    JsonValue root = tryParse(mapJson);
    if (root == null || root.getValueType() != JsonValue.ValueType.OBJECT) {
      return mapJson;
    }
    JsonObject object = root.asJsonObject();
    JsonObjectBuilder builder = null;
    for (var entry : object.entrySet()) {
      if (entry.getValue() instanceof JsonString string) {
        String raw = string.getString();
        String transformed = transform.apply(raw);
        if (!raw.equals(transformed)) {
          if (builder == null) {
            builder = JsonProviderHolder.provider().createObjectBuilder(object);
          }
          builder.add(entry.getKey(), transformed);
        }
      }
    }
    return builder == null ? mapJson : builder.build().toString();
  }

  private static JsonValue parse(String json) {
    try (JsonReader reader = JsonProviderHolder.provider().createReader(new StringReader(json))) {
      return reader.readValue();
    }
  }

  /**
   * Parses {@code json}, returning {@code null} for input that is not valid JSON (no token to act
   * on), so the decrypt path leaves malformed/legacy values for the downstream serializer to
   * report.
   */
  private static JsonValue tryParse(String json) {
    try {
      return parse(json);
    } catch (JsonParsingException e) {
      return null;
    }
  }
}
