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

import run.ratchet.spi.internal.StringKeyNormalizer;

/** Normalizes the scheduler node id at configuration and runtime boundaries. */
public final class NodeIdNormalizer {
  public static final int MAX_LENGTH = 64;

  private NodeIdNormalizer() {}

  public static String normalize(String id) {
    String normalized = StringKeyNormalizer.required(id, "node id");
    if (normalized.length() > MAX_LENGTH) {
      throw new IllegalArgumentException(
          "Node id must be at most "
              + MAX_LENGTH
              + " UTF-16 code units, got "
              + normalized.length());
    }
    return normalized;
  }
}
