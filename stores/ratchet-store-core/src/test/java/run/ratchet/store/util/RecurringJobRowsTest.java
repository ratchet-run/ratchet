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
package run.ratchet.store.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class RecurringJobRowsTest {
  @Test
  void hydratesLiteralStoredRecurringTargetAndRejectsBlankTargets() {
    Instant now = Instant.parse("2026-12-01T06:00:00Z");
    Object[] row = {
      UUID.randomUUID(),
      0,
      0,
      "NONE",
      0,
      0,
      "0 * * * * ?",
      "UTC",
      now,
      false,
      null,
      null,
      null,
      null,
      null,
      null,
      "platform ",
      now,
      null,
      false,
      "SKIP",
      0
    };
    assertEquals("platform ", RecurringJobRows.hydrate(row).executionTarget());
    row[16] = " ";
    assertThrows(IllegalArgumentException.class, () -> RecurringJobRows.hydrate(row));
  }
}
