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
package run.ratchet.api;

import java.util.Locale;
import run.ratchet.api.internal.KeyCharacters;

/**
 * The spelling and portable storage width of each kind of scheduler key.
 *
 * <p>Widths count UTF-16 code units ({@link String#length()}). Some existing write paths accept
 * values beyond a column's width. Normalization does not perform Unicode composition or remove
 * interior whitespace. The cluster wake-up representation of a node is defined separately by {@link
 * NodeIdentity}.
 */
@Incubating
public enum KeyRule {
  /** Optional printable ASCII key; blank input clears the key. */
  BUSINESS_KEY("Business key", 255),
  /** Optional printable ASCII key; blank input supplies no explicit key. */
  IDEMPOTENCY_KEY("Idempotency key", 36),
  /** Optional tag, stripped with {@link String#strip()} and lowercased with the root locale. */
  TAG("Tag", 64),
  /** Optional printable ASCII resource name; blank input supplies no resource. */
  RESOURCE_NAME("Resource name", 100),
  /** Required printable ASCII key for a partition set. */
  PARTITION_SET_KEY("Partition key", 36),
  /** Required, stripped node ID used for routing, heartbeats and distributed lock ownership. */
  NODE_ID("Node id", 64),
  /**
   * Required, stripped lock name. New acquisitions reject ISO controls and enforce the storage
   * width.
   */
  LOCK_NAME("Lock name", 128),
  /**
   * Required, stripped signal key. New waits reject ISO control characters and enforce the declared
   * width.
   */
  SIGNAL_KEY("Signal key", 255),
  /**
   * Required, stripped name of an explicit execution target. New names reject ISO controls and must
   * fit the declared width.
   */
  EXECUTION_TARGET("Execution target", 64);

  private final String label;
  private final int maxLength;

  KeyRule(String label, int maxLength) {
    this.label = label;
    this.maxLength = maxLength;
  }

  /**
   * Returns the declared width of this kind of key.
   *
   * @return maximum length in UTF-16 code units
   */
  public int maxLength() {
    return maxLength;
  }

  /**
   * Returns the normal form for this key kind, preserving the existing handling of absent values. A
   * supplied tag must contain no ISO controls and fit its declared width. ASCII spaces alone keep
   * their historical empty spelling. Other nonempty tags must stay nonempty after stripping.
   *
   * @param value supplied key
   * @return normalized key, or null for absent optional keys
   * @throws IllegalArgumentException when the key violates this kind's input rules
   */
  public @Nullable String normalize(@Nullable String value) {
    return switch (this) {
      case TAG -> {
        if (value == null) yield null;
        rejectControls(value);
        String tag = value.strip().toLowerCase(Locale.ROOT);
        if (tag.isEmpty() && !value.trim().isEmpty()) {
          throw new IllegalArgumentException(
              "Tag becomes empty after stripping Unicode whitespace");
        }
        KeyCharacters.requireWidth(tag, maxLength, label);
        yield tag;
      }
      case BUSINESS_KEY, RESOURCE_NAME -> {
        if (value == null || value.isBlank()) yield null;
        String key = value.trim();
        yield key.isEmpty() ? null : printableAscii(key);
      }
      case IDEMPOTENCY_KEY, PARTITION_SET_KEY -> {
        String key = value == null ? null : value.trim();
        if (key == null || key.isBlank()) {
          if (this == PARTITION_SET_KEY)
            throw new IllegalArgumentException(label + " must not be blank");
          yield null;
        }
        yield printableAscii(key);
      }
      case NODE_ID, LOCK_NAME, SIGNAL_KEY, EXECUTION_TARGET -> {
        rejectControls(value);
        String key = requiredStripped(value);
        KeyCharacters.requireWidth(key, maxLength, label);
        yield key;
      }
    };
  }

  /**
   * Normalizes a lookup or cleanup key without applying write-time character or width limits. Use
   * this for existing data when a stricter input rule would prevent locating an older record.
   * Printable-ASCII key kinds apply {@link String#trim()} to a nonblank lookup while retaining a
   * supplied blank filter. Tags also remove legacy ASCII edge controls and fold case. A nonempty
   * legacy tag that would newly become empty after stripping requires a replacement. The other key
   * kinds require a nonblank value and strip surrounding Unicode whitespace.
   *
   * @param value the key supplied for lookup
   * @return the lookup spelling, including null for an absent optional filter
   * @throws IllegalArgumentException for a missing or blank required Unicode key or a tag whose
   *     legacy spelling becomes empty after stripping
   */
  public @Nullable String normalizeForLookup(@Nullable String value) {
    return switch (this) {
      case BUSINESS_KEY, IDEMPOTENCY_KEY, RESOURCE_NAME, PARTITION_SET_KEY -> trimForLookup(value);
      case TAG -> value == null ? null : stripTag(value.trim());
      case NODE_ID, LOCK_NAME, SIGNAL_KEY, EXECUTION_TARGET -> requiredStripped(value);
    };
  }

  /**
   * Normalizes a supplied lookup key when the caller permits the key to be absent. Supplied values
   * follow the same rules as {@link #normalizeForLookup(String)}.
   *
   * @param value the supplied key, or null when absent
   * @return the lookup spelling, or null for an absent key
   */
  public @Nullable String normalizeOptionalForLookup(@Nullable String value) {
    return value == null ? null : normalizeForLookup(value);
  }

  void rejectControls(@Nullable String value) {
    KeyCharacters.rejectControls(value, label);
  }

  private String requiredStripped(@Nullable String value) {
    return KeyCharacters.requireStripped(value, label.toLowerCase(Locale.ROOT));
  }

  private static String stripTag(String value) {
    String tag = value.strip().toLowerCase(Locale.ROOT);
    if (tag.isEmpty() && !value.trim().isEmpty()) {
      throw new IllegalArgumentException("Tag becomes empty after stripping Unicode whitespace");
    }
    return tag;
  }

  private static @Nullable String trimForLookup(@Nullable String value) {
    if (value == null || value.isBlank()) return value;
    String trimmed = value.trim();
    return trimmed.isEmpty() ? value : trimmed;
  }

  private String printableAscii(String key) {
    if (key.length() > maxLength) {
      throw new IllegalArgumentException(
          label + " must be at most " + maxLength + " characters, got " + key.length());
    }
    for (int i = 0; i < key.length(); i++) {
      char c = key.charAt(i);
      if (c < 0x20 || c > 0x7e) {
        throw new IllegalArgumentException(
            label + " must contain only printable ASCII characters (U+0020-U+007E)");
      }
    }
    return key;
  }
}
