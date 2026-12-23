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
package run.ratchet.store.sql.api;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verifyNoInteractions;

import jakarta.enterprise.context.Dependent;
import org.junit.jupiter.api.Test;
import run.ratchet.api.RatchetOptions;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.store.sql.SqlDialects;
import run.ratchet.store.sql.SqlStoreBootstrap;

class SqlEntityManagerProviderTest {
  @Test
  void defaultProviderIsDependent() {
    assertTrue(SqlEntityManagerProvider.class.isAnnotationPresent(Dependent.class));
  }

  @Test
  void missingPersistenceContextFailsBeforeTheIsolationCheck() {
    var dialect = mock(SqlStoreBootstrap.class);
    var store =
        new SqlJobStoreImpl(
            new SqlEntityManagerProvider(),
            mock(MetricsCollector.class),
            RatchetOptions.defaults());
    try (var dialects = mockStatic(SqlDialects.class)) {
      dialects.when(() -> SqlDialects.requireSingle(SqlJobStoreImpl.class)).thenReturn(dialect);
      var message = assertThrows(IllegalStateException.class, store::initialize).getMessage();
      assertTrue(message.contains(SqlEntityManagerProvider.class.getName()));
      assertTrue(message.contains("returned no EntityManager"));
      assertTrue(message.contains("Jakarta EE component"));
      assertTrue(message.contains("RatchetLifecycle.start()"));
      assertTrue(message.contains("GlassFish 8"));
      verifyNoInteractions(dialect);
    }
  }
}
