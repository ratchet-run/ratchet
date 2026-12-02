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
 * Normalizes idempotency keys to the UUID-sized subset supported identically by every bundled
 * store.
 *
 * <p>The ASCII restriction is intentional. Oracle may count a {@code VARCHAR2(36)} in bytes, while
 * other stores support Unicode keys with different byte and character limits. Printable ASCII is
 * one byte and round-trips unchanged across stores, so the 36-character limit has the same meaning
 * in every store.
 */
public final class IdempotencyKeyNormalizer {

  private IdempotencyKeyNormalizer() {}

  public static String normalize(String key) {
    return KeyRule.IDEMPOTENCY_KEY.normalize(key);
  }
}
