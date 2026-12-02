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
import java.util.Properties;
import java.util.UUID;

abstract class AdditionalFixture extends KeyFixture {
  static final String RAW_NODE = " rehearsal-legacy-node ";
  static final String NODE = RAW_NODE.strip();
  static final String SIGNAL = "rehearsal-signal";
  static final String RAW_SIGNAL = SIGNAL + "\u3000";
  static final String GPU_NODE = "rehearsal-gpu-node";

  static Path inventory() {
    return Path.of(System.getenv("ACCEPT_IDS"));
  }

  static UUID id(String key) throws Exception {
    var ids = new Properties();
    try (var input = Files.newInputStream(inventory())) {
      ids.load(input);
    }
    return UUID.fromString(ids.getProperty(key));
  }
}
