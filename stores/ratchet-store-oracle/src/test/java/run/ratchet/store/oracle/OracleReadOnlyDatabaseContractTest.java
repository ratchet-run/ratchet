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

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Properties;
import run.ratchet.tck.store.AbstractReadOnlyDatabaseContract;
import run.ratchet.tck.store.JobStoreContractFixture;

class OracleReadOnlyDatabaseContractTest extends AbstractReadOnlyDatabaseContract {

  private final OracleTestFixture fixture = new OracleTestFixture();

  @Override
  protected JobStoreContractFixture fixture() {
    return fixture;
  }

  /**
   * Reopens the pluggable database in the other mode. With {@code FORCE}, sessions that are open
   * stay connected: they can still read, and their writes fail with ORA-16000 while the database is
   * read-only and succeed again once it is writable. The method returns only when a new connection
   * opens, so the test does not go on before the database accepts connections again.
   */
  @Override
  protected void setReadOnly(boolean readOnly) throws Exception {
    Properties administrator = new Properties();
    administrator.setProperty("user", "sys");
    administrator.setProperty("password", fixture.container().getPassword());
    administrator.setProperty("internal_logon", "sysdba");
    try (Connection connection =
            DriverManager.getConnection(fixture.container().getJdbcUrl(), administrator);
        Statement statement = connection.createStatement()) {
      statement.execute(
          "ALTER PLUGGABLE DATABASE OPEN " + (readOnly ? "READ ONLY" : "READ WRITE") + " FORCE");
    }
    awaitConnections();
  }

  private void awaitConnections() throws Exception {
    for (int i = 0; ; i++) {
      try (Connection connection = fixture.openConnection()) {
        return;
      } catch (SQLException opening) {
        if (i == 60) throw opening;
        Thread.sleep(500);
      }
    }
  }

  @Override
  protected boolean isRefusedWrite(Throwable cause) {
    return cause instanceof SQLException sql && sql.getErrorCode() == 16000;
  }
}
