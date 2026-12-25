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
package run.ratchet.quarkus.runtime;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;

class JobLogOptionsTest {
  @Test
  @ResourceLock(Resources.SYSTEM_PROPERTIES)
  void bindsLogPolicy() {
    String enabled = System.setProperty("ratchet.logs.save-enabled", "true");
    String level = System.setProperty("ratchet.logs.min-level", "debug");
    try {
      var options = new RatchetRuntimeProducers().ratchetOptions().maintenance();
      assertTrue(options.logSaveEnabled());
      assertEquals("DEBUG", options.logMinLevel());
    } finally {
      restore("ratchet.logs.save-enabled", enabled);
      restore("ratchet.logs.min-level", level);
    }
  }

  private static void restore(String key, String value) {
    if (value == null) System.clearProperty(key);
    else System.setProperty(key, value);
  }
}
