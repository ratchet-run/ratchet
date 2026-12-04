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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.oracle.OracleContainer;
import run.ratchet.store.migration.SchemaMigrationDialect;
import run.ratchet.store.migration.SchemaMigrationException;
import run.ratchet.store.migration.SchemaMigrator;
import run.ratchet.tck.store.AbstractSchemaMigratorContract;
import run.ratchet.tck.store.JdbcDriverDataSource;

/**
 * Runs {@link SchemaMigrator} against a virgin Oracle Testcontainer (no init script). Verifies that
 * the migrator brings the schema up from empty, is idempotent on re-run, and converges when two
 * migrators race — Oracle holds the lock as an {@code EXCLUSIVE} table lock on a dedicated
 * connection because its DDL auto-commits and it has no grant-free session-level advisory lock.
 */
class OracleSchemaMigratorIT extends AbstractSchemaMigratorContract {

  @SuppressWarnings("resource")
  private static final OracleContainer CONTAINER =
      new OracleContainer("gvenzl/oracle-free:slim-faststart")
          .withDatabaseName("ratchet_migrator_it")
          .withUsername("ratchet")
          .withPassword("ratchet")
          // Oracle's SGA needs far more than Docker's default 64 MB /dev/shm; without this the
          // instance OOMs while opening the database (ORA-03113).
          .withSharedMemorySize(2L * 1024 * 1024 * 1024)
          .withStartupTimeout(Duration.ofMinutes(5));

  @BeforeAll
  static void start() {
    CONTAINER.start();
  }

  @AfterAll
  static void stop() {
    CONTAINER.stop();
  }

  @Override
  protected DataSource dataSource() {
    return new JdbcDriverDataSource(
        CONTAINER.getJdbcUrl(), CONTAINER.getUsername(), CONTAINER.getPassword());
  }

  @Override
  protected SchemaMigrationDialect dialect() {
    return new OracleSchemaMigrationDialect();
  }

  @Override
  protected Connection newJdbcConnection() throws SQLException {
    return DriverManager.getConnection(
        CONTAINER.getJdbcUrl(), CONTAINER.getUsername(), CONTAINER.getPassword());
  }

  /**
   * Oracle folds unquoted identifiers to upper case in the data dictionary, and {@code
   * DatabaseMetaData#getTables} matches the stored (upper-case) name case-sensitively. The shared
   * contract probes with the lower-case table name, so resolve existence through {@code
   * user_tables} with the name upper-cased instead.
   */
  @Override
  protected boolean tableExists(String name) throws SQLException {
    try (Connection c = newJdbcConnection();
        PreparedStatement s =
            c.prepareStatement("SELECT 1 FROM user_tables WHERE table_name = ?")) {
      s.setString(1, name.toUpperCase(Locale.ROOT));
      try (ResultSet rs = s.executeQuery()) {
        return rs.next();
      }
    }
  }

  /**
   * Oracle has no {@code DROP DATABASE}; reset to virgin by dropping every table in the test user's
   * schema (the migrator's own tables plus the {@code ratchet_schema_lock} and {@code
   * ratchet_schema_version} ledgers it creates).
   */
  @Override
  protected void resetDatabase() throws SQLException {
    try (Connection c = newJdbcConnection();
        Statement s = c.createStatement()) {
      List<String> tables = new ArrayList<>();
      try (ResultSet rs = s.executeQuery("SELECT table_name FROM user_tables")) {
        while (rs.next()) {
          tables.add(rs.getString(1));
        }
      }
      for (String table : tables) {
        s.execute("DROP TABLE \"" + table + "\" CASCADE CONSTRAINTS PURGE");
      }
    }
  }

  private void corruptRecordedChecksum(String version) throws SQLException {
    try (Connection c = newJdbcConnection();
        PreparedStatement s =
            c.prepareStatement(
                "UPDATE ratchet_schema_version SET checksum = ? WHERE version = ?")) {
      s.setString(1, "not-the-current-checksum");
      s.setString(2, version);
      s.executeUpdate();
    }
  }

  @Test
  void rejectsPreviouslyAppliedMigrationWithDifferentChecksum() throws Exception {
    resetDatabase();

    SchemaMigrator.MigrationResult first =
        new SchemaMigrator(dataSource(), new OracleSchemaMigrationDialect()).migrate();
    assertTrue(first.appliedCount() > 0, "expected at least one migration applied");

    String firstVersion = first.applied().get(0).version();
    corruptRecordedChecksum(firstVersion);

    SchemaMigrationException ex =
        assertThrows(
            SchemaMigrationException.class,
            () -> new SchemaMigrator(dataSource(), new OracleSchemaMigrationDialect()).migrate());
    assertTrue(ex.getMessage().contains("Checksum mismatch"), () -> "got: " + ex.getMessage());
    assertTrue(ex.getMessage().contains(firstVersion), () -> "got: " + ex.getMessage());
  }

  @Test
  void v022WidensPopulatedByteColumnAndKeepsIndexedUnicodeKeysDistinct(@TempDir Path resources)
      throws Exception {
    resetDatabase();
    SchemaMigrator migrator = new SchemaMigrator(dataSource(), dialect());
    Path legacy = Files.createDirectory(resources.resolve("oracle-v021"));
    for (var script : migrator.discoverMigrations()) {
      if (Integer.parseInt(script.version()) > 21) break;
      Files.writeString(legacy.resolve(Path.of(script.resourceName()).getFileName()), script.sql());
    }
    // Give only the historical scripts to the same migrator that executes and records V022.
    Thread thread = Thread.currentThread();
    ClassLoader original = thread.getContextClassLoader();
    try (var loader = new URLClassLoader(new URL[] {resources.toUri().toURL()}, original)) {
      thread.setContextClassLoader(loader);
      var baseline = new SchemaMigrator(dataSource(), dialect(), "oracle-v021").migrate();
      assertEquals(21, baseline.appliedCount());
    } finally {
      thread.setContextClassLoader(original);
    }
    String prefix = "界".repeat(63);
    try (var c = newJdbcConnection();
        var s = c.createStatement()) {
      OracleSchedulerKeyWidths.assertWidths(c, "B");
      s.executeUpdate("INSERT INTO scheduler_node VALUES ('before', SYSTIMESTAMP, SYSTIMESTAMP)");
      try (var insert =
          c.prepareStatement("INSERT INTO scheduler_node VALUES (?, SYSTIMESTAMP, SYSTIMESTAMP)")) {
        insert.setString(1, prefix + "一");
        assertEquals(12899, assertThrows(SQLException.class, insert::executeUpdate).getErrorCode());
      }
    }
    assertEquals(
        List.of("022"),
        migrator.migrate().applied().stream().map(script -> script.version()).toList());
    try (var c = newJdbcConnection();
        var s = c.createStatement()) {
      OracleSchedulerKeyWidths.assertWidths(c, "C");
      try (var insert =
          c.prepareStatement("INSERT INTO scheduler_node VALUES (?, SYSTIMESTAMP, SYSTIMESTAMP)")) {
        for (String key : List.of(prefix + "一", prefix + "二", "🚀".repeat(32))) {
          insert.setString(1, key);
          assertEquals(1, insert.executeUpdate());
        }
      }
      try (var rows = s.executeQuery("SELECT node_id FROM scheduler_node")) {
        var ids = new HashSet<String>();
        while (rows.next()) ids.add(rows.getString(1));
        assertEquals(Set.of("before", prefix + "一", prefix + "二", "🚀".repeat(32)), ids);
      }
      String signal = "界".repeat(255);
      byte[] jobId = new byte[16];
      try (var job =
              c.prepareStatement(
                  "INSERT INTO scheduler_job (job_id, job_type, payload, idempotency_key, created_at) VALUES (?, 'SINGLE', '{}', 'keys501', SYSTIMESTAMP)");
          var queue =
              c.prepareStatement(
                  "INSERT INTO scheduler_job_queue (job_id, job_type, scheduled_time, updated_at, signal_key) VALUES (?, 'SINGLE', SYSTIMESTAMP, SYSTIMESTAMP, ?)");
          var tag =
              c.prepareStatement("INSERT INTO scheduler_job_tag (job_id, tag) VALUES (?, ?)")) {
        job.setBytes(1, jobId);
        job.executeUpdate();
        queue.setBytes(1, jobId);
        queue.setString(2, signal);
        queue.executeUpdate();
        tag.setBytes(1, jobId);
        for (String value : List.of(prefix + "一", prefix + "二")) {
          tag.setString(2, value);
          tag.executeUpdate();
        }
      }
      try (var lookup =
          c.prepareStatement(
              "SELECT t.tag, q.signal_key FROM scheduler_job_queue q JOIN scheduler_job_tag t ON q.job_id=t.job_id WHERE q.signal_key=?")) {
        lookup.setString(1, signal);
        try (var rows = lookup.executeQuery()) {
          var tags = new HashSet<String>();
          while (rows.next()) {
            tags.add(rows.getString(1));
            assertEquals(signal, rows.getString(2));
          }
          assertEquals(Set.of(prefix + "一", prefix + "二"), tags);
        }
      }
      try (var indexes =
          s.executeQuery(
              "SELECT status FROM user_indexes WHERE index_name IN ('IDX_SIGNAL_KEY_STATUS','IDX_JOB_TAG_TAG_JOB','IDX_RESOURCE_WAITER_ORDER')")) {
        int count = 0;
        while (indexes.next()) {
          assertEquals("VALID", indexes.getString(1));
          count++;
        }
        assertEquals(3, count);
      }
      try (var order =
          s.executeQuery(
              "SELECT descend FROM user_ind_columns WHERE index_name='IDX_RESOURCE_WAITER_ORDER' ORDER BY column_position")) {
        var directions = new ArrayList<String>();
        while (order.next()) directions.add(order.getString(1));
        assertEquals(List.of("ASC", "DESC", "ASC", "ASC"), directions);
      }
    }
  }

  @Test
  void v005ToleratesMissingLegacyJobTypeConstraints() throws Exception {
    resetDatabase();
    SchemaMigrator migrator = new SchemaMigrator(dataSource(), new OracleSchemaMigrationDialect());
    migrator.migrate();

    try (Connection c = newJdbcConnection();
        Statement s = c.createStatement()) {
      s.executeUpdate("DELETE FROM ratchet_schema_version WHERE version = '005'");
      s.execute("ALTER TABLE scheduler_job DROP CONSTRAINT chk_job_type");
      s.execute("ALTER TABLE scheduler_job_queue DROP CONSTRAINT chk_queue_job_type");
      s.execute("ALTER TABLE scheduler_job_archive DROP CONSTRAINT chk_archive_job_type");
    }

    SchemaMigrator.MigrationResult result = migrator.migrate();

    assertTrue(
        result.applied().stream().anyMatch(script -> script.version().equals("005")),
        "expected V005 to be reapplied");
  }
}
