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

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import run.ratchet.tck.store.AbstractReadOnlyDatabaseContract;
import run.ratchet.tck.store.JobStoreContractFixture;

class PostgresqlReadOnlyDatabaseContractTest extends AbstractReadOnlyDatabaseContract {

  private final PostgresqlTestFixture fixture = new PostgresqlTestFixture();

  @Override
  protected JobStoreContractFixture fixture() {
    return fixture;
  }

  /** A standby gives the same error, but it cannot become the primary and go back. */
  @Override
  protected void setReadOnly(boolean readOnly) throws Exception {
    try (Connection connection = fixture.openConnection();
        Statement statement = connection.createStatement()) {
      statement.execute("SET default_transaction_read_only = off");
      statement.execute(
          "ALTER SYSTEM SET default_transaction_read_only = " + (readOnly ? "on" : "off"));
      statement.execute("SELECT pg_reload_conf()");
    }
    awaitReadOnly(readOnly);
  }

  /**
   * Waits until every open session uses the new value. The server tells its open sessions about the
   * reload one after another, and starts no new session until it has told them all. A session
   * reloads before it runs its next statement. So once a new session shows the value, one more
   * connection proves that the server has told every session.
   */
  private void awaitReadOnly(boolean readOnly) throws Exception {
    String expected = readOnly ? "on" : "off";
    for (int i = 0; i < 100; i++) {
      try (Connection connection = fixture.openConnection();
          Statement statement = connection.createStatement();
          var setting = statement.executeQuery("SHOW default_transaction_read_only")) {
        setting.next();
        if (expected.equals(setting.getString(1))) {
          fixture.openConnection().close();
          return;
        }
      }
      Thread.sleep(50);
    }
    throw new AssertionError("default_transaction_read_only did not become " + expected);
  }

  @Override
  protected boolean isRefusedWrite(Throwable cause) {
    return cause instanceof SQLException sql && "25006".equals(sql.getSQLState());
  }
}
