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
package release.check;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;

abstract class KeyFixture {
  static final String CLEAN = "rehearsal-lock";
  static final String PADDED = "\u3000" + CLEAN + "\u2028";
  static final String RENAMED = "rehearsal-renamed-lock";
  static final Map<String, String> BEFORE = Map.of(CLEAN, "original-owner", PADDED, "second-owner");
  static final Map<String, String> AFTER = Map.of(CLEAN, "original-owner", RENAMED, "second-owner");
  static final Set<String> RAW_TAGS = Set.of(" GPU ", "gpu");

  static java.util.List<String> gpuTags(java.util.Collection<String> tags) {
    check(tags.contains("recurring-annotation"), "original recurring registration tag");
    return tags.stream().filter(tag -> "gpu".equalsIgnoreCase(tag.strip())).toList();
  }

  static UUID master() throws Exception {
    var ids = new Properties();
    try (var input = Files.newInputStream(Path.of(System.getenv("IDS")))) {
      ids.load(input);
    }
    return UUID.fromString(ids.getProperty("master"));
  }

  static void check(boolean condition, String message) {
    if (!condition) throw new IllegalStateException(message);
  }
}
