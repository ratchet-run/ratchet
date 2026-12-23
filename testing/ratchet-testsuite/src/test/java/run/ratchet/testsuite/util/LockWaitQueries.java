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
package run.ratchet.testsuite.util;

import java.sql.Connection;
import java.sql.SQLException;
import javax.sql.DataSource;

/** Queries for observing the waiter and holder in a database lock race. */
public final class LockWaitQueries {
  private LockWaitQueries() {}

  /** Returns whether the connection's server reports itself as MariaDB. */
  public static boolean isMariaDb(Connection connection) throws SQLException {
    return connection.getMetaData().getDatabaseProductVersion().contains("MariaDB");
  }

  /** Returns a count query that finds the waiter blocked by the holder, in that parameter order. */
  public static String blockedSession(String dbType, DataSource dataSource) throws SQLException {
    // JdbcContainerExtension grants access to the MySQL, MariaDB and Oracle lock-wait views.
    return switch (dbType) {
      case "mysql" -> mysqlBlockedSession(dataSource);
      case "postgresql" ->
          """
          SELECT COUNT(*) FROM unnest(pg_blocking_pids(CAST(? AS integer))) AS b(pid)
          WHERE b.pid = CAST(? AS integer)
          """;
      case "sqlserver" ->
          """
          SELECT COUNT(*) FROM sys.dm_exec_requests
          WHERE session_id = ? AND blocking_session_id = ?
          """;
      case "oracle" -> "SELECT COUNT(*) FROM v$session WHERE sid = ? AND blocking_session = ?";
      default -> throw new AssertionError("Unsupported database for lock-wait observation");
    };
  }

  private static String mysqlBlockedSession(DataSource dataSource) throws SQLException {
    try (var connection = dataSource.getConnection()) {
      if (isMariaDb(connection)) {
        return """
            SELECT COUNT(*)
            FROM information_schema.INNODB_LOCK_WAITS w
            JOIN information_schema.INNODB_TRX r ON r.trx_id = w.requesting_trx_id
            JOIN information_schema.INNODB_TRX b ON b.trx_id = w.blocking_trx_id
            WHERE r.trx_mysql_thread_id = ? AND b.trx_mysql_thread_id = ?
            """;
      }
    }
    return """
        SELECT COUNT(*)
        FROM performance_schema.data_lock_waits w
        JOIN information_schema.INNODB_TRX r ON r.trx_id = w.REQUESTING_ENGINE_TRANSACTION_ID
        JOIN information_schema.INNODB_TRX b ON b.trx_id = w.BLOCKING_ENGINE_TRANSACTION_ID
        WHERE r.trx_mysql_thread_id = ? AND b.trx_mysql_thread_id = ?
        """;
  }
}
