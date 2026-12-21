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
package run.ratchet.store.mysql;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import run.ratchet.tck.store.AbstractReadOnlyDatabaseContract;
import run.ratchet.tck.store.JobStoreContractFixture;

class MysqlReadOnlyDatabaseContractTest extends AbstractReadOnlyDatabaseContract {

  private final MysqlTestFixture fixture = new MysqlTestFixture();

  @Override
  protected JobStoreContractFixture fixture() {
    return fixture;
  }

  @Override
  protected void setReadOnly(boolean readOnly) throws Exception {
    try (Connection connection =
            DriverManager.getConnection(
                MysqlTestFixture.jdbcUrl(), "root", MysqlTestFixture.password());
        Statement statement = connection.createStatement()) {
      // On MySQL each of these settings also switches the other one in this direction.
      // MariaDB has only read_only.
      String on = MysqlTestFixture.MARIADB ? "read_only" : "super_read_only";
      statement.execute(readOnly ? "SET GLOBAL " + on + " = ON" : "SET GLOBAL read_only = OFF");
    }
  }

  @Override
  protected boolean isRefusedWrite(Throwable cause) {
    return cause instanceof SQLException sql && sql.getErrorCode() == 1290;
  }
}
