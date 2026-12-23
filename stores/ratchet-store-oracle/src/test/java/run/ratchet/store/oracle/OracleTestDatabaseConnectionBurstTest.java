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

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Checks that the Oracle test database accepts a burst of connections like those from tests that
 * open a new connection for each statement.
 */
class OracleTestDatabaseConnectionBurstTest {

  private static final int THREADS = 16;
  private static final int CONNECTIONS_PER_THREAD = 15;

  private final OracleTestFixture fixture = new OracleTestFixture();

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
