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
package run.ratchet.consumer.sql;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.concurrent.TimeUnit;
import java.util.jar.JarFile;
import org.junit.jupiter.api.Test;
import run.ratchet.consumer.ConsumerProcess;

class MultipleSqlDialectsIT {
  @Test
  void fatJarRejectsBothInstalledSqlDialects() throws Exception {
    try (var jar = new JarFile("target/sql-consumer-1.0-SNAPSHOT.jar")) {
      var entries = jar.stream().map(e -> e.getName()).toList();
      assertThat(entries).anyMatch(n -> n.startsWith("BOOT-INF/lib/ratchet-store-mysql-"));
      assertThat(entries).anyMatch(n -> n.startsWith("BOOT-INF/lib/ratchet-store-postgresql-"));
    }
    try (var database = SqlDatabase.start("postgresql")) {
      var command =
          new ArrayList<>(ConsumerProcess.command("sql-consumer", "--consumer.verify=true"));
      database.properties().forEach((key, value) -> command.add("--" + key + "=" + value));
      var output = Path.of("target/multiple-sql-dialects.log");
      var process =
          new ProcessBuilder(command)
              .redirectErrorStream(true)
              .redirectOutput(output.toFile())
              .start();
      try {
        assertThat(process.waitFor(90, TimeUnit.SECONDS)).as("packaged process exits").isTrue();
        String log = Files.readString(output);
        assertThat(process.exitValue()).withFailMessage("%s", log).isNotZero();
        assertThat(log)
            .contains(
                "Ratchet requires exactly one SQL dialect",
                "MysqlSqlDialectProvider",
                "PostgresqlSqlDialectProvider");
      } finally {
        process.destroyForcibly().waitFor(10, TimeUnit.SECONDS);
      }
    }
  }
}
