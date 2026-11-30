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
package run.ratchet.store.migration;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

class StoredKeyCheckTest {
  @Test
  void boundsTheNumberAndSizeOfDiagnosticSamples() {
    var check = new StoredKeyCheck();
    for (int n = 0; n < 100; n++) {
      check.inspect("long_keys", "id", "\u3000" + n + "x".repeat(10000) + "尾\u2028");
    }
    String message = assertThrows(SchemaMigrationException.class, check::requireClean).getMessage();
    assertEquals(20, message.split("long_keys.id", -1).length - 1);
    assertTrue(message.contains("\\u3000"));
    assertTrue(message.contains("code points omitted"));
    assertTrue(message.contains("尾\\u2028"));
    assertTrue(message.length() < 5000);
  }
}
