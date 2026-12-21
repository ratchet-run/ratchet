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

import jakarta.enterprise.context.ApplicationScoped;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Locale;
import run.ratchet.store.migration.SchemaMigrationDialect;
import run.ratchet.store.migration.SchemaMigrationException;
import run.ratchet.store.migration.SchemaMigrator;

/** MySQL/MariaDB schema migration dialect: session-level {@code GET_LOCK} advisory lock. */
@ApplicationScoped
public class MysqlSchemaMigrationDialect implements SchemaMigrationDialect {

  private static final String LOCK_NAME = "ratchet_schema_migration";
  private static final String INITIAL_SCHEMA = "V001__initial_schema.sql";
  private static final String EXACT_STRING_KEYS = "V021__exact_string_keys.sql";
  private static final String TRACE_COLUMN =
      "trace_id_extracted    VARCHAR(55) GENERATED ALWAYS AS"
          + " (JSON_UNQUOTE(JSON_EXTRACT(trace_context, '$.traceparent'))) STORED";

  @Override
  public String id() {
    return "mysql";
  }

  @Override
  public String migrationExecutionSql(Connection connection, SchemaMigrator.MigrationScript script)
      throws SQLException {
    String resource = script.resourceName();
    return switch (resource.substring(resource.lastIndexOf('/') + 1)) {
      case INITIAL_SCHEMA -> initialSchemaSql(connection, script.sql());
      case EXACT_STRING_KEYS -> exactStringKeysSql(connection, script.sql());
      default -> script.sql();
    };
  }

  private static String exactStringKeysSql(Connection connection, String sql) throws SQLException {
    // The consolidated schema already has the wider column of V033. Keep room for its longer tags.
    try (Statement statement = connection.createStatement();
        ResultSet columns =
            statement.executeQuery(
                """
                SELECT 1 FROM information_schema.columns
                WHERE table_schema = DATABASE() AND table_name = 'scheduler_job_archive'
                  AND column_name = 'tags' AND data_type = 'mediumtext'
                """)) {
      return columns.next()
          ? sql.replace("MODIFY tags VARCHAR(512)", "MODIFY tags MEDIUMTEXT")
          : sql;
    }
  }

  private static String initialSchemaSql(Connection connection, String sql) throws SQLException {
    String explicitNull = TRACE_COLUMN + " NULL";
    if (!sql.contains(explicitNull)) {
      return sql;
    }
    try (Statement statement = connection.createStatement();
        ResultSet version = statement.executeQuery("SELECT VERSION()")) {
      // MySQL Connector/J can report MySQL for MariaDB. Query the server version directly.
      if (version.next() && version.getString(1).toLowerCase(Locale.ROOT).contains("mariadb")) {
        // MariaDB treats generated columns as nullable but rejects the explicit NULL modifier.
        return sql.replace(explicitNull, TRACE_COLUMN);
      }
      return sql;
    }
  }

  @Override
  public void validateAdditionalSchema(Connection connection) throws SQLException {
    try (Statement statement = connection.createStatement()) {
      try (ResultSet table =
          statement.executeQuery(
              """
              SELECT engine FROM information_schema.tables
              WHERE table_schema = DATABASE() AND table_name = 'scheduler_job_tag_guard'
              """)) {
        if (!table.next() || !"InnoDB".equalsIgnoreCase(table.getString(1))) {
          throw new SchemaMigrationException("MySQL job tag guard table must use InnoDB");
        }
      }
      try (ResultSet column =
          statement.executeQuery(
              """
              SELECT column_name FROM information_schema.columns
              WHERE table_schema = DATABASE() AND table_name = 'scheduler_job_tag_guard'
                AND column_name = 'bucket_id' AND data_type = 'smallint'
                AND column_type LIKE '%unsigned%'
              """)) {
        if (!column.next()) {
          throw new SchemaMigrationException(
              "MySQL job tag guard requires an unsigned smallint bucket");
        }
      }
      try (ResultSet key =
          statement.executeQuery(
              "SHOW INDEX FROM scheduler_job_tag_guard WHERE Key_name = 'PRIMARY'")) {
        if (!key.next()
            || !"bucket_id".equalsIgnoreCase(key.getString("Column_name"))
            || key.next()) {
          throw new SchemaMigrationException(
              "MySQL job tag guard requires a primary key on bucket_id");
        }
      }
      try (ResultSet buckets =
          statement.executeQuery(
              "SELECT COUNT(*), MIN(bucket_id), MAX(bucket_id) FROM scheduler_job_tag_guard")) {
        int expected = MysqlTagOperations.TAG_BUCKET_COUNT;
        if (!buckets.next()
            || buckets.getLong(1) != expected
            || buckets.getInt(2) != 0
            || buckets.getInt(3) != expected - 1) {
          throw new SchemaMigrationException("MySQL job tag guard buckets are missing or invalid");
        }
      }
      try (ResultSet claimIndex =
          statement.executeQuery(
              "SHOW INDEX FROM scheduler_job_execution WHERE Key_name = 'uq_execution_job_claim'")) {
        if (!isClaimIndexColumn(claimIndex, 1, "job_id")
            || !isClaimIndexColumn(claimIndex, 2, "claim_seq")
            || claimIndex.next()) {
          throw new SchemaMigrationException(
              "MySQL execution history requires a visible unique index on (job_id, claim_seq)");
        }
      }
    }
  }

  private static boolean isClaimIndexColumn(ResultSet index, int position, String column)
      throws SQLException {
    return index.next()
        && index.getInt("Seq_in_index") == position
        && column.equalsIgnoreCase(index.getString("Column_name"))
        && index.getInt("Non_unique") == 0
        && index.getObject("Sub_part") == null
        && isVisibleIndex(index);
  }

  private static boolean isVisibleIndex(ResultSet index) throws SQLException {
    var metadata = index.getMetaData();
    for (int i = 1; i <= metadata.getColumnCount(); i++) {
      String label = metadata.getColumnLabel(i);
      if ("Visible".equalsIgnoreCase(label)) return "YES".equalsIgnoreCase(index.getString(i));
      if ("Ignored".equalsIgnoreCase(label)) return "NO".equalsIgnoreCase(index.getString(i));
    }
    // Older MariaDB releases have no index visibility setting.
    return true;
  }

  @Override
  public String createVersionTableSql() {
    return """
        CREATE TABLE IF NOT EXISTS ratchet_schema_version
        (
            version     VARCHAR(20)  NOT NULL,
            applied_at  DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            description VARCHAR(200) NOT NULL,
            checksum    VARCHAR(64)  NULL,
            PRIMARY KEY (version)
        ) ENGINE = InnoDB
          DEFAULT CHARSET = utf8mb4
          COLLATE = utf8mb4_unicode_ci\
        """;
  }

  @Override
  public String recordVersionSql() {
    return "INSERT INTO ratchet_schema_version (version, description, checksum) VALUES (?, ?, ?)"
        + " ON DUPLICATE KEY UPDATE description = VALUES(description),"
        + " checksum = VALUES(checksum)";
  }

  @Override
  public boolean usesDedicatedLockConnection() {
    return false;
  }

  @Override
  public void acquireLock(Connection connection) throws SQLException {
    try (Statement statement = connection.createStatement();
        ResultSet resultSet = statement.executeQuery("SELECT GET_LOCK('" + LOCK_NAME + "', 30)")) {
      if (!resultSet.next() || resultSet.getInt(1) != 1) {
        throw new SchemaMigrationException("Timed out acquiring MySQL schema migration lock");
      }
    }
  }

  @Override
  public void releaseLock(Connection connection) throws SQLException {
    try (Statement statement = connection.createStatement();
        ResultSet resultSet = statement.executeQuery("SELECT RELEASE_LOCK('" + LOCK_NAME + "')")) {
      if (!resultSet.next() || resultSet.getInt(1) != 1) {
        throw new SQLException("Failed to release MySQL schema migration lock");
      }
    }
  }
}
