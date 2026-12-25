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

import java.sql.DriverManager;
import java.time.Duration;
import run.ratchet.tck.store.JdbcLockWait;
import run.ratchet.tck.store.JpaContainerFixture;
import run.ratchet.tck.store.sql.AbstractSqlBusinessKeyHoldRaceTest;

class OracleBusinessKeyHoldRaceTest extends AbstractSqlBusinessKeyHoldRaceTest {

  private final OracleTestFixture fixture = new OracleTestFixture();

  @Override
  protected JpaContainerFixture fixture() {
    return fixture;
  }

  @Override
  protected long sessionId() {
    return fixture.currentSessionId("SELECT TO_NUMBER(SYS_CONTEXT('USERENV', 'SID')) FROM dual");
  }

  @Override
  protected boolean awaitBlockedSession(long waiter, long holder, Duration timeout) {
    // The ratchet user cannot read v$session. The container gives SYSTEM the same password.
    var container = fixture.container();
    return JdbcLockWait.awaitBlockedSession(
        () ->
            DriverManager.getConnection(container.getJdbcUrl(), "system", container.getPassword()),
        "SELECT COUNT(*) FROM v$session WHERE sid = ? AND blocking_session = ?",
        timeout,
        waiter,
        holder);
  }
}
