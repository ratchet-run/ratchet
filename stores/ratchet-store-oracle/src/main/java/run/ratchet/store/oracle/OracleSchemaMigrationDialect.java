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

import jakarta.enterprise.context.ApplicationScoped;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.regex.Pattern;
import run.ratchet.store.migration.SchemaMigrationDialect;
import run.ratchet.store.migration.SchemaMigrationException;
import run.ratchet.store.migration.SchemaMigrator;

/**
 * Oracle schema migration dialect.
 *
 * <p>Oracle has no grant-free session-level advisory lock and its DDL auto-commits, so the
 * migration lock is held as an {@code EXCLUSIVE} table lock on a dedicated connection (see {@link
 * #usesDedicatedLockConnection()}). The version-record upsert is a {@code MERGE}.
 */
@ApplicationScoped
public class OracleSchemaMigrationDialect implements SchemaMigrationDialect {

  // WAIT N is in seconds; a second migrator that cannot acquire the lock within this window fails
  // loudly.
  private static final int LOCK_WAIT_SECONDS = 120;
  private static final int ORA_NAME_ALREADY_USED = 955;
  private static final int ORA_RESOURCE_BUSY = 54;

  private static final Pattern USER_VIEW =
      Pattern.compile("\\bFROM user_(tab_columns|tables|indexes|constraints)\\b");

  @Override
  public String id() {
    return "oracle";
  }

  @Override
  public String migrationExecutionSql(Connection connection, SchemaMigrator.MigrationScript script)
      throws SQLException {
    if (!script.resourceName().endsWith("/V022__scheduler_key_character_widths.sql")) {
      String name = script.resourceName();
      String folder = name.substring(0, name.lastIndexOf('/'));
      boolean bundled = folder.equals(SchemaMigrator.defaultMigrationPrefix(this));
      return bundled ? readCurrentSchema(script.sql()) : script.sql();
    }
    // The consolidated schema already has the CLOB of V029. Oracle cannot change it back to
    // VARCHAR2.
    try (Statement statement = connection.createStatement();
        ResultSet columns =
            statement.executeQuery(
                """
                SELECT 1 FROM all_tab_columns
                WHERE owner = SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')
                  AND table_name = 'SCHEDULER_JOB_ARCHIVE'
                  AND column_name = 'TAGS' AND data_type = 'CLOB'
                """)) {
      return columns.next() ? script.sql().replace(", tags VARCHAR2(512 CHAR)", "") : script.sql();
    }
  }

  /**
   * Makes the checks of released scripts read the current schema. The {@code user_} views list the
   * objects of the connected user, but the DDL of a script changes the current schema. Scripts from
   * a custom folder run as written, because this does not parse SQL.
   */
  private static String readCurrentSchema(String sql) {
    return USER_VIEW
        .matcher(sql)
        .replaceAll(
            "FROM (SELECT * FROM all_$1 WHERE owner = SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA'))");
  }

  @Override
  public String createVersionTableSql() {
    // Oracle's CREATE TABLE IF NOT EXISTS is 23ai-only, and the engine runs this statement without
    // catching already-exists errors, so wrap a plain CREATE TABLE in a PL/SQL block that swallows
    // ORA-00955 (name already used). That keeps re-runs idempotent across Oracle versions. The
    // statement runs under the migration lock, so there is no concurrent-create race to handle.
    return """
        BEGIN
          EXECUTE IMMEDIATE 'CREATE TABLE ratchet_schema_version
          (
              version     VARCHAR2(20)  NOT NULL,
              applied_at  TIMESTAMP(6)  DEFAULT SYSTIMESTAMP NOT NULL,
              description VARCHAR2(200) NOT NULL,
              checksum    VARCHAR2(64),
              CONSTRAINT pk_ratchet_schema_version PRIMARY KEY (version)
          )';
        EXCEPTION
          WHEN OTHERS THEN
            IF SQLCODE != -955 THEN
              RAISE;
            END IF;
        END;\
        """;
  }

  @Override
  public String recordVersionSql() {
    return "MERGE INTO ratchet_schema_version t"
        + " USING (SELECT ? AS version, ? AS description, ? AS checksum FROM dual) s"
        + " ON (t.version = s.version)"
        + " WHEN MATCHED THEN UPDATE SET t.description = s.description,"
        + " t.checksum = s.checksum"
        + " WHEN NOT MATCHED THEN INSERT (version, description, checksum)"
        + " VALUES (s.version, s.description, s.checksum)";
  }

  @Override
  public boolean usesDedicatedLockConnection() {
    return true;
  }

  /**
   * Acquires the Oracle migration lock on a dedicated connection.
   *
   * <p>Oracle DDL auto-commits, which would release any transactional lock held on the migration
   * connection itself, and {@code DBMS_LOCK} requires an EXECUTE grant that managed users often
   * lack. Instead a tiny dedicated {@code ratchet_schema_lock} table is locked {@code IN EXCLUSIVE
   * MODE} on a second connection that never runs DDL, so the lock survives the migration's
   * per-script commits. The lock table is separate from {@code ratchet_schema_version} on purpose:
   * an EXCLUSIVE lock on the ledger would block the migration connection's own ledger writes.
   */
  @Override
  public void acquireLock(Connection connection) throws SQLException {
    try (Statement statement = connection.createStatement()) {
      // Plain CREATE TABLE rather than IF NOT EXISTS (which is 23ai-only): the lock table is
      // created before the lock is held, so two migrators can race here. The ORA-00955 catch below
      // handles the loser of that race and keeps this portable across Oracle versions.
      statement.execute(
          "CREATE TABLE ratchet_schema_lock (lock_name VARCHAR2(128) NOT NULL,"
              + " CONSTRAINT pk_ratchet_schema_lock PRIMARY KEY (lock_name))");
    } catch (SQLException e) {
      // ORA-00955: a concurrent migrator created the lock table first. Any other error is fatal.
      if (e.getErrorCode() != ORA_NAME_ALREADY_USED) {
        throw e;
      }
    }
    connection.setAutoCommit(false);
    try (Statement statement = connection.createStatement()) {
      statement.execute(
          "LOCK TABLE ratchet_schema_lock IN EXCLUSIVE MODE WAIT " + LOCK_WAIT_SECONDS);
    } catch (SQLException e) {
      if (e.getErrorCode() == ORA_RESOURCE_BUSY) {
        throw new SchemaMigrationException(
            "Timed out after "
                + LOCK_WAIT_SECONDS
                + "s acquiring the Oracle schema migration lock; another migrator held it longer"
                + " than the wait window.",
            e);
      }
      throw e;
    }
  }

  @Override
  public void releaseLock(Connection connection) throws SQLException {
    // Commit releases the EXCLUSIVE table lock; the dedicated lock connection is closed by the
    // engine immediately afterward.
    connection.commit();
  }
}
