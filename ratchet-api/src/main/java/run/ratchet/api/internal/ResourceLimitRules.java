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
import run.ratchet.api.ResourceLimit;

/**
 * Normalizes resource limits to values supported identically by every store.
 *
 * <p>The limit key is {@code VARCHAR(100)}. Oracle counts bytes and SQL Server uses the collation's
 * code page, so printable ASCII makes the 100-character limit mean the same thing in every store.
 */
public final class ResourceLimitRules {

  public static final int MAX_NAME_LENGTH = KeyRule.RESOURCE_NAME.maxLength();
  public static final int MAX_DESCRIPTION_LENGTH = 255;

  private ResourceLimitRules() {}

  public static String normalizeName(String name) {
    return KeyRule.RESOURCE_NAME.normalize(name);
  }

  public static ResourceLimit normalize(ResourceLimit limit) {
    return ResourceLimit.normalizeForStorage(limit);
  }
}
