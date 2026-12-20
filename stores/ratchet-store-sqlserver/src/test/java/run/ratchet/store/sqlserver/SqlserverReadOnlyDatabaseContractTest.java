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
package run.ratchet.store.sqlserver;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import run.ratchet.tck.store.AbstractReadOnlyDatabaseContract;
import run.ratchet.tck.store.JobStoreContractFixture;

class SqlserverReadOnlyDatabaseContractTest extends AbstractReadOnlyDatabaseContract {

  private final SqlserverTestFixture fixture = new SqlserverTestFixture();

  @Override
  protected JobStoreContractFixture fixture() {
    return fixture;
  }

  /** The switch ends every open transaction and session in the database. */
  @Override
  protected void setReadOnly(boolean readOnly) throws Exception {
    try (Connection connection = fixture.openConnection();
        Statement statement = connection.createStatement()) {
      String database = connection.getCatalog();
      statement.execute("USE master");
      statement.execute(
          "ALTER DATABASE [%s] SET %s WITH ROLLBACK IMMEDIATE"
              .formatted(database, readOnly ? "READ_ONLY" : "READ_WRITE"));
    }
  }

  @Override
  protected boolean isRefusedWrite(Throwable cause) {
    return cause instanceof SQLException sql && sql.getErrorCode() == 3906;
  }
}
