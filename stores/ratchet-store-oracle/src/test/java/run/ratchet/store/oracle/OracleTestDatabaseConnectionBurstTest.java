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
package run.ratchet.store.oracle;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Some tests open a new connection for each statement they run. The listener counts every new
 * connection against the database's process limit and learns the real number of processes only
 * every few seconds. Once a burst of new connections reaches the limit, the listener refuses
 * connections with ORA-12516 until it next hears from the database. The shared test database must
 * have room for such a burst.
 */
class OracleTestDatabaseConnectionBurstTest {

  private static final int THREADS = 16;
  private static final int CONNECTIONS_PER_THREAD = 15;

  private final OracleTestFixture fixture = new OracleTestFixture();

  /** A burst passes only when it falls between two reports, so also check the limit itself. */
  @Test
  void allowsMoreProcessesThanTheImageDefault() throws Exception {
    Properties administrator = new Properties();
    administrator.setProperty("user", "sys");
    administrator.setProperty("password", fixture.container().getPassword());
    administrator.setProperty("internal_logon", "sysdba");
    try (Connection connection =
            DriverManager.getConnection(fixture.container().getJdbcUrl(), administrator);
        Statement statement = connection.createStatement();
        ResultSet processes =
            statement.executeQuery("SELECT value FROM v$parameter WHERE name = 'processes'")) {
      assertTrue(processes.next());
      assertEquals("1000", processes.getString(1));
    }
  }

  @Test
  @Timeout(value = 2, unit = TimeUnit.MINUTES)
  void acceptsABurstOfNewConnections() throws Exception {
    ExecutorService pool = Executors.newFixedThreadPool(THREADS);
    try {
      List<Future<List<String>>> threads = new ArrayList<>();
      for (int i = 0; i < THREADS; i++) {
        threads.add(pool.submit(this::connectRepeatedly));
      }
      List<String> refusals = new ArrayList<>();
      for (Future<List<String>> thread : threads) {
        refusals.addAll(thread.get());
      }
      assertTrue(
          refusals.isEmpty(),
          () ->
              refusals.size()
                  + " of "
                  + THREADS * CONNECTIONS_PER_THREAD
                  + " connections failed, first: "
                  + refusals.get(0));
    } finally {
      pool.shutdownNow();
    }
  }

  private List<String> connectRepeatedly() {
    List<String> refusals = new ArrayList<>();
    for (int i = 0; i < CONNECTIONS_PER_THREAD; i++) {
      try (Connection connection = fixture.openConnection()) {
        // Opening the connection is the whole check.
      } catch (SQLException refused) {
        refusals.add(refused.getMessage());
      }
    }
    return refusals;
  }
}
