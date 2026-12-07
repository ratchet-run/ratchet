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
package run.ratchet.store.migration.internal;

import java.util.List;
import java.util.Locale;
import java.util.Objects;

/** The fixed tag rule for the 0.6.0 normalize-job-tags-v1 migration. */
public final class LegacyTagNormalization {
  private LegacyTagNormalization() {}

  public static List<String> normalize(List<String> tags) {
    return tags.stream()
        .map(Objects::requireNonNull)
        .map(tag -> tag.trim().toLowerCase(Locale.ROOT))
        .distinct()
        .toList();
  }
}
