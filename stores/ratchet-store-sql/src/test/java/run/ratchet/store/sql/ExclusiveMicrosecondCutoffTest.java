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
package run.ratchet.store.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Instant;
import org.junit.jupiter.api.Test;

class ExclusiveMicrosecondCutoffTest {
  @Test
  void fractionalCutoffBeforeEpochIncludesThePrecedingMicrosecond() {
    var cutoff = new ExclusiveMicrosecondCutoff(Instant.EPOCH.minusNanos(1));
    assertEquals(Instant.EPOCH.minusNanos(1_000), cutoff.floor());
    assertEquals("<=", cutoff.operator());
  }

  @Test
  void fractionalCutoffInLastSqlMicrosecondStaysInYear9999() {
    Instant lastMicrosecond = Instant.parse("9999-12-31T23:59:59.999999Z");
    var cutoff = new ExclusiveMicrosecondCutoff(lastMicrosecond.plusNanos(999));
    assertEquals(lastMicrosecond, cutoff.timestamp().toInstant());
    assertEquals("<=", cutoff.operator());
  }
}
