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
package run.ratchet.tck.store.sql;

import com.github.dockerjava.api.command.InspectContainerResponse;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.Properties;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.oracle.OracleContainer;

/**
 * The Oracle database that every Ratchet test suite starts when it runs against Oracle.
 *
 * <p>The image allows 200 processes and uses about 90 itself. The listener counts each new
 * connection against that limit but learns the real number of processes only every few seconds, so
 * a burst of about 100 new connections makes it refuse connections with ORA-12516 until its next
 * update. Tests that open a connection for each statement make such bursts, so this container
 * raises the limit to {@value #PROCESSES}.
 *
 * <p>Each start reads the limit back, so a container without room for bursts fails at startup
 * instead of with ORA-12516 later.
 */
public class OracleTestContainer extends OracleContainer {

  /** The process limit that leaves room for bursts of test connections. */
  public static final int PROCESSES = 1000;

  private static final String IMAGE = "gvenzl/oracle-free:slim-faststart";

  public OracleTestContainer() {
    super(IMAGE);
    // Oracle's SGA needs far more than Docker's default 64 MB /dev/shm. Without this the instance
    // runs out of memory while opening the database (ORA-03113).
    withSharedMemorySize(2L * 1024 * 1024 * 1024);
    // The image runs this script before it reports the database ready.
    withCopyToContainer(
        Transferable.of(
            """
            WHENEVER SQLERROR EXIT FAILURE
            ALTER SYSTEM SET processes = %s SCOPE = SPFILE;
            SHUTDOWN IMMEDIATE
            STARTUP
            """
                .formatted(PROCESSES)),
        "/container-entrypoint-startdb.d/processes.sql");
    withStartupTimeout(Duration.ofMinutes(5));
  }

  @Override
  protected void containerIsStarted(InspectContainerResponse containerInfo) {
    super.containerIsStarted(containerInfo);
    try (Connection connection = connectAsSysdba();
        Statement statement = connection.createStatement();
        ResultSet processes =
            statement.executeQuery("SELECT value FROM v$parameter WHERE name = 'processes'")) {
      String value = processes.next() ? processes.getString(1) : "no row";
      if (!Integer.toString(PROCESSES).equals(value)) {
        throw new IllegalStateException(
            "Oracle processes limit is " + value + ", expected " + PROCESSES);
      }
    } catch (SQLException e) {
      throw new IllegalStateException("Failed to read the Oracle processes limit", e);
    }
  }

  private Connection connectAsSysdba() {
    Properties properties = new Properties();
    properties.setProperty("user", "sys");
    properties.setProperty("password", getPassword());
    properties.setProperty("internal_logon", "sysdba");

    // The ready log line can precede the first successful connection after the restart.
    long start = System.nanoTime();
    while (true) {
      try {
        // DriverManager offers only the drivers that the caller's class loader can see. The
        // container's own driver works in every suite.
        return getJdbcDriverInstance().connect(getJdbcUrl(), properties);
      } catch (SQLException e) {
        if (System.nanoTime() - start >= Duration.ofSeconds(60).toNanos()) {
          throw new IllegalStateException("Failed to connect to Oracle as SYSDBA", e);
        }
        try {
          Thread.sleep(500);
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException("Interrupted while waiting for Oracle", interrupted);
        }
      }
    }
  }
}
