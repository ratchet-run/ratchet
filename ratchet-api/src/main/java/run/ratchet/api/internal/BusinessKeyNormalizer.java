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

import run.ratchet.api.KeyRule;

/**
 * Normalizes business keys to the subset supported identically by every bundled store.
 *
 * <p>The ASCII restriction is intentional. Oracle may count a {@code VARCHAR2(255)} in bytes, while
 * other stores support Unicode keys with different byte and character limits. Printable ASCII is
 * one byte and round-trips unchanged across stores, so the 255-character limit has the same meaning
 * for every SQL store and for MongoDB's indexed key.
 */
public final class BusinessKeyNormalizer {

  public static final int MAX_LENGTH = KeyRule.BUSINESS_KEY.maxLength();

  private BusinessKeyNormalizer() {}

  public static String normalize(String key) {
    return KeyRule.BUSINESS_KEY.normalize(key);
  }
}
