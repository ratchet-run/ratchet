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
package run.ratchet.ri.core;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.time.Clock;
import org.junit.jupiter.api.Test;
import run.ratchet.api.RatchetOptions;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.store.spi.JobAuditStore;

class DefaultJobLoggerFactoryTest {
  @Test
  void subclassOwnsItsStorage() {
    var factory = new DefaultJobLoggerFactory(Clock.systemUTC()) {};
    assertNull(
        factory.configure(
            RatchetOptions.builder().maintenance(m -> m.logSaveEnabled(true)).build().maintenance(),
            mock(JobAuditStore.class),
            new BatchCompletionTransaction(),
            mock(MetricsCollector.class)));
  }

  @Test
  void disabledByDefaultOrMissingStore() {
    var factory = new DefaultJobLoggerFactory(Clock.systemUTC());
    var defaults = RatchetOptions.builder().build().maintenance();
    assertFalse(defaults.logSaveEnabled());
    assertEquals("INFO", defaults.logMinLevel());
    assertNull(
        factory.configure(
            defaults,
            mock(JobAuditStore.class),
            new BatchCompletionTransaction(),
            mock(MetricsCollector.class)));
    assertNull(
        factory.configure(
            RatchetOptions.builder().maintenance(m -> m.logSaveEnabled(true)).build().maintenance(),
            null,
            new BatchCompletionTransaction(),
            mock(MetricsCollector.class)));
  }

  @Test
  void rejectsUnknownLevel() {
    var error =
        assertThrows(
            IllegalArgumentException.class,
            () -> RatchetOptions.builder().maintenance(m -> m.logMinLevel("LOUD")).build());
    assertTrue(error.getMessage().contains("ratchet.logs.min-level"));
  }
}
