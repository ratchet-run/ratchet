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
package run.ratchet.store.postgresql;

import java.time.Duration;
import run.ratchet.tck.store.JdbcLockWait;
import run.ratchet.tck.store.JpaContainerFixture;
import run.ratchet.tck.store.sql.AbstractSqlBusinessKeyHoldRaceTest;

class PostgresqlBusinessKeyHoldRaceTest extends AbstractSqlBusinessKeyHoldRaceTest {

  private final PostgresqlTestFixture fixture = new PostgresqlTestFixture();

  @Override
  protected JpaContainerFixture fixture() {
    return fixture;
  }

  @Override
  protected long sessionId() {
    return fixture.currentSessionId("SELECT pg_backend_pid()");
  }

  @Override
  protected boolean awaitBlockedSession(long waiter, long holder, Duration timeout) {
    return JdbcLockWait.awaitBlockedSession(
        fixture::openConnection,
        "SELECT COUNT(*) FROM pg_stat_activity WHERE pid = ? AND ? = ANY (pg_blocking_pids(pid))",
        timeout,
        Math.toIntExact(waiter),
        Math.toIntExact(holder));
  }
}
