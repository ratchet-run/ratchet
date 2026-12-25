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
package run.ratchet.tck.store;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.UUID;
import run.ratchet.tck.store.AbstractJobAuditStoreContract.RawLog;

/** Reads saved job log rows straight from a SQL database, without decryption. */
public final class SqlJobLogs {

  private SqlJobLogs() {}

  /** Reads one row and closes the connection. */
  public static RawLog read(Connection connection, UUID id) throws SQLException {
    try (connection;
        var query =
            connection.prepareStatement(
                "SELECT message, mdc FROM scheduler_job_log WHERE log_id = ?")) {
      if ("PostgreSQL".equals(connection.getMetaData().getDatabaseProductName())) {
        query.setObject(1, id);
      } else {
        query.setBytes(1, SqlDialectTestSupport.uuidToBigEndianBytes(id));
      }
      try (var rows = query.executeQuery()) {
        if (!rows.next()) throw new AssertionError("No job log row " + id);
        return new RawLog(rows.getString(1), rows.getString(2));
      }
    }
  }
}
