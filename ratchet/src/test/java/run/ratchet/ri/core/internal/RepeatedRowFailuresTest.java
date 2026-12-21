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
package run.ratchet.ri.core.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import run.ratchet.ri.core.internal.RepeatedRowFailures.Report;

class RepeatedRowFailuresTest {
  private final AtomicLong now = new AtomicLong();
  private final RepeatedRowFailures failures = new RepeatedRowFailures(now::get);

  @Test
  void reportsAChangedFailureAgain() {
    UUID id = UUID.randomUUID();
    assertEquals(Report.FIRST, failures.report(id, IllegalArgumentException.class));
    assertEquals(Report.REPEATED, failures.report(id, IllegalArgumentException.class));
    assertEquals(Report.FIRST, failures.report(id, IllegalStateException.class));
  }

  @Test
  void reportsOverflowOnceAndStartsOverAfterTenMinutes() {
    for (int i = 0; i < 100; i++) {
      assertEquals(Report.FIRST, failures.report(new UUID(0, i), RuntimeException.class));
    }
    UUID extra = new UUID(0, 100);
    assertEquals(Report.LIMIT_REACHED, failures.report(extra, RuntimeException.class));
    now.set(Duration.ofMinutes(10).toNanos() - 1);
    assertEquals(Report.UNLISTED, failures.report(extra, RuntimeException.class));
    assertEquals(Report.REPEATED, failures.report(new UUID(0, 0), RuntimeException.class));
    now.incrementAndGet();
    assertEquals(Report.FIRST, failures.report(new UUID(0, 0), RuntimeException.class));
    assertEquals(Report.FIRST, failures.report(extra, RuntimeException.class));
  }
}
