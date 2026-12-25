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
package run.ratchet.testsuite.startup;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.fail;
import static run.ratchet.testsuite.util.DataSourceResources.dataSourceClassName;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import run.ratchet.testsuite.infra.JdbcDatabaseConfig;

final class ServerPool implements AutoCloseable {
  private final String name = "RatchetPool-" + UUID.randomUUID();
  private final Path home;

  ServerPool(Path home) {
    this.home = home;
  }

  void create(JdbcDatabaseConfig config) throws IOException, InterruptedException {
    String properties =
        "URL=%s:User=%s:Password=%s"
            .formatted(
                EarDataSource.url(config).replace(":", "\\:").replace("=", "\\="),
                config.username(),
                config.password());
    asadmin(
        "create-jdbc-connection-pool",
        "--datasourceclassname=" + dataSourceClassName(config.dbType()),
        "--restype=javax.sql.DataSource",
        "--property=" + properties,
        name);
    asadmin("create-jdbc-resource", "--connectionpoolid=" + name, EarDataSource.GLOBAL);
  }

  @Override
  public void close() throws IOException, InterruptedException {
    // Cascade removes the JNDI resource even if deployment fails.
    asadmin("delete-jdbc-connection-pool", "--cascade=true", name);
  }

  private void asadmin(String... args) throws IOException, InterruptedException {
    var command =
        new ArrayList<>(
            List.of(
                home.resolve("bin/asadmin").toString(),
                "--host",
                "127.0.0.1",
                "--port",
                System.getProperty("testsuite.admin.port"),
                "--user",
                "admin",
                "--interactive=false"));
    command.addAll(List.of(args));
    var process =
        new ProcessBuilder(command)
            .redirectOutput(ProcessBuilder.Redirect.INHERIT)
            .redirectError(ProcessBuilder.Redirect.INHERIT)
            .start();
    try {
      if (!process.waitFor(60, TimeUnit.SECONDS)) fail("Timed out running asadmin " + args[0]);
      assertEquals(0, process.exitValue(), "asadmin " + args[0]);
    } finally {
      if (process.isAlive()) process.destroyForcibly();
    }
  }
}
