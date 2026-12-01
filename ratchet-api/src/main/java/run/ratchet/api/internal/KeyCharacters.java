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

/** Character validation for new keys before their boundary-specific whitespace handling. */
public final class KeyCharacters {
  private KeyCharacters() {}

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
}
