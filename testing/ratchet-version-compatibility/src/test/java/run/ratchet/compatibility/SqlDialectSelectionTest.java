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
package run.ratchet.compatibility;

import static org.junit.jupiter.api.Assertions.*;

import jakarta.persistence.EntityManager;
import java.io.IOException;
import java.lang.reflect.Proxy;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.Enumeration;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import run.ratchet.api.RatchetOptions;
import run.ratchet.spi.NoOpMetricsCollector;
import run.ratchet.store.mysql.MysqlJobStoreFactory;

class SqlDialectSelectionTest {
  @TempDir Path directory;

  @Test
  void noProviderFailsBeforeDatabaseAccess() throws Exception {
    assertEquals("Ratchet requires exactly one SQL dialect; found []", failure(List.of()));
  }

  @Test
  void factoryCannotRunADifferentSingleDialect() throws Exception {
    String postgres = "run.ratchet.store.postgresql.PostgresqlSqlDialectProvider";
    assertEquals(
        "Ratchet factory requires run.ratchet.store.mysql.MysqlSqlDialectProvider but the"
            + " deployment supplies "
            + postgres,
        failure(List.of(postgres)));
  }

  private String failure(List<String> providers) throws Exception {
    var descriptor = Files.write(directory.resolve("providers"), providers).toUri().toURL();
    var previous = Thread.currentThread().getContextClassLoader();
    var deployment =
        new ClassLoader(previous) {
          @Override
          public Enumeration<URL> getResources(String name) throws IOException {
            return name.equals("META-INF/services/run.ratchet.store.sql.SqlDialectProvider")
                ? Collections.enumeration(List.of(descriptor))
                : super.getResources(name);
          }
        };
    var em =
        (EntityManager)
            Proxy.newProxyInstance(
                deployment,
                new Class<?>[] {EntityManager.class},
                (p, m, a) -> {
                  throw new AssertionError("Unexpected database access " + m);
                });
    try {
      Thread.currentThread().setContextClassLoader(deployment);
      return assertThrows(
              IllegalStateException.class,
              () ->
                  MysqlJobStoreFactory.create(
                      em, RatchetOptions.defaults(), new NoOpMetricsCollector()))
          .getMessage();
    } finally {
      Thread.currentThread().setContextClassLoader(previous);
    }
  }
}
