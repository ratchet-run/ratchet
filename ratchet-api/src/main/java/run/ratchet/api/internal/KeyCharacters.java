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
package run.ratchet.api.internal;

import run.ratchet.api.Nullable;

/** Shared character, whitespace and storage-width checks for API key rules. */
public final class KeyCharacters {
  private KeyCharacters() {}

  /** Strips surrounding whitespace from a required API or wire value. */
  public static String requireStripped(@Nullable String value, String label) {
    if (value == null) throw new IllegalArgumentException(label + " must not be null or blank");
    String stripped = value.strip();
    if (stripped.isEmpty()) {
      throw new IllegalArgumentException(label + " must not be null or blank");
    }
    return stripped;
  }

  /**
   * Checks a supplied key for ISO control characters without changing its spelling.
   *
   * @param value a new input, before whitespace normalization, or null
   * @param label field name used in the error message
   * @throws IllegalArgumentException when the input contains an ISO control character
   */
  public static void rejectControls(@Nullable String value, String label) {
    if (value != null && value.chars().anyMatch(Character::isISOControl)) {
      throw new IllegalArgumentException(label + " must not contain ISO control characters");
    }
  }

  /**
   * Checks the UTF-16 width of the spelling that will be stored.
   *
   * @param key normalized storage key
   * @param maxLength maximum number of UTF-16 code units
   * @param label field name used in the error message
   * @throws IllegalArgumentException when the key exceeds the limit
   */
  public static void requireWidth(String key, int maxLength, String label) {
    if (key.length() > maxLength) {
      throw new IllegalArgumentException(
          label + " must be at most " + maxLength + " UTF-16 code units, got " + key.length());
    }
  }
}
