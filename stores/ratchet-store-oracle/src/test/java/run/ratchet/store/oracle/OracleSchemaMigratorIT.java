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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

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
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.ext.ScriptUtils;
import org.testcontainers.jdbc.JdbcDatabaseDelegate;
import org.testcontainers.oracle.OracleContainer;
import run.ratchet.store.migration.SchemaMigrationDialect;
import run.ratchet.store.migration.SchemaMigrationException;
import run.ratchet.store.migration.SchemaMigrator;
import run.ratchet.store.sql.SqlDialectCodec;
import run.ratchet.tck.store.AbstractSchemaMigratorContract;
import run.ratchet.tck.store.JdbcDriverDataSource;
import run.ratchet.tck.store.sql.OracleTestContainer;

/**
 * Runs {@link SchemaMigrator} against a virgin Oracle Testcontainer (no init script). Verifies that
 * the migrator brings the schema up from empty, is idempotent on re-run, and converges when two
 * migrators race — Oracle holds the lock as an {@code EXCLUSIVE} table lock on a dedicated
 * connection because its DDL auto-commits and it has no grant-free session-level advisory lock.
 */
class OracleSchemaMigratorIT extends AbstractSchemaMigratorContract {

  @SuppressWarnings("resource")
  private static final OracleContainer CONTAINER =
      new OracleTestContainer()
          .withDatabaseName("ratchet_migrator_it")
          .withUsername("ratchet")
          .withPassword("ratchet");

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
  protected Object storedId(UUID id) {
    return SqlDialectCodec.ORACLE.uuid(id);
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
    migrateThrough(resources, migrator, 21);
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
        List.of("022", "023", "024", "025", "026", "027", "028", "029", "030", "031"),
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
  void v023PreservesPopulatedNullsTextAndPropertyIndexAcrossRetry(@TempDir Path resources)
      throws Exception {
    resetDatabase();
    SchemaMigrator migrator = new SchemaMigrator(dataSource(), dialect());
    migrateThrough(resources, migrator, 22);

    try (var connection = newJdbcConnection();
        var sql = connection.createStatement()) {
      sql.executeUpdate(
          """
          INSERT INTO scheduler_job (job_id, job_type, payload, idempotency_key, created_at)
          VALUES (HEXTORAW('00000000000000000000000000000001'), 'SINGLE', '{}', 'property646', SYSTIMESTAMP)
          """);
      sql.executeUpdate(
          """
          INSERT INTO scheduler_job_properties (job_id, property_key, value) VALUES
              (HEXTORAW('00000000000000000000000000000001'), 'legacy.null', NULL),
              (HEXTORAW('00000000000000000000000000000001'), 'legacy.text', 'café')
          """);
    }
    assertEquals(
        List.of("023", "024", "025", "026", "027", "028", "029", "030", "031"),
        migrator.migrate().applied().stream().map(script -> script.version()).toList());
    try (var connection = newJdbcConnection();
        var sql = connection.createStatement()) {
      try (var rows =
          sql.executeQuery(
              "SELECT property_key, value, value_is_empty FROM scheduler_job_properties ORDER BY property_key")) {
        assertTrue(rows.next());
        assertEquals("legacy.null", rows.getString(1));
        assertNull(rows.getString(2));
        assertFalse(rows.getBoolean(3));
        assertTrue(rows.next());
        assertEquals("legacy.text", rows.getString(1));
        assertEquals("café", rows.getString(2));
        assertFalse(rows.getBoolean(3));
        assertFalse(rows.next());
      }
      try (var index =
          sql.executeQuery(
              """
          SELECT i.status, c.column_name FROM user_indexes i
          JOIN user_ind_columns c ON c.index_name = i.index_name
          WHERE i.index_name = 'IDX_PROPERTY_KV' ORDER BY c.column_position
          """)) {
        var columns = new ArrayList<String>();
        while (index.next()) {
          assertEquals("VALID", index.getString(1));
          columns.add(index.getString(2));
        }
        assertEquals(List.of("PROPERTY_KEY", "VALUE"), columns);
      }

      assertEquals(
          2290,
          assertThrows(
                  SQLException.class,
                  () ->
                      sql.executeUpdate(
                          "UPDATE scheduler_job_properties SET value_is_empty = TRUE WHERE property_key = 'legacy.text'"))
              .getErrorCode());
      sql.executeUpdate(
          "UPDATE scheduler_job_properties SET value_is_empty = TRUE WHERE property_key = 'legacy.null'");
      // Model an interruption after Oracle commits the DDL and before the ledger write.
      sql.executeUpdate("DELETE FROM ratchet_schema_version WHERE version = '023'");
    }
    assertEquals(
        List.of("023"),
        migrator.migrate().applied().stream().map(script -> script.version()).toList());
    assertEquals(0, migrator.migrate().appliedCount());
    try (var connection = newJdbcConnection();
        var sql = connection.createStatement();
        var rows =
            sql.executeQuery(
                "SELECT value, value_is_empty FROM scheduler_job_properties WHERE property_key = 'legacy.null'")) {
      assertTrue(rows.next());
      assertNull(rows.getString(1));
      assertTrue(rows.getBoolean(2));
    }
  }

  @Test
  void v023RejectsAnIncompatiblePreexistingMarker(@TempDir Path resources) throws Exception {
    resetDatabase();
    SchemaMigrator migrator = new SchemaMigrator(dataSource(), dialect());
    migrateThrough(resources, migrator, 22);

    String expectedCheck =
        ", CONSTRAINT chk_job_property_empty CHECK (value_is_empty = FALSE OR value IS NULL)";
    var incompatibleDefinitions =
        List.of(
            "VARCHAR2(5) DEFAULT 'FALSE' NOT NULL",
            "BOOLEAN DEFAULT FALSE" + expectedCheck,
            "BOOLEAN DEFAULT TRUE NOT NULL" + expectedCheck,
            "BOOLEAN DEFAULT FALSE NOT NULL",
            "BOOLEAN DEFAULT FALSE NOT NULL" + expectedCheck + " DISABLE NOVALIDATE",
            "BOOLEAN DEFAULT FALSE NOT NULL" + expectedCheck + " ENABLE NOVALIDATE",
            "BOOLEAN DEFAULT FALSE NOT NULL, CONSTRAINT chk_job_property_empty CHECK (value_is_empty IS NOT NULL)");
    for (String definition : incompatibleDefinitions) {
      try (var connection = newJdbcConnection();
          var sql = connection.createStatement()) {
        sql.execute("ALTER TABLE scheduler_job_properties ADD (value_is_empty " + definition + ")");
        SQLException failure = assertThrows(SQLException.class, migrator::migrate, definition);
        assertEquals(1430, failure.getErrorCode(), definition);
        try (var versions =
            sql.executeQuery("SELECT 1 FROM ratchet_schema_version WHERE version = '023'")) {
          assertFalse(versions.next(), definition);
        }
        sql.execute(
            "ALTER TABLE scheduler_job_properties DROP COLUMN value_is_empty CASCADE CONSTRAINTS");
      }
    }
  }

  private void migrateThrough(Path resources, SchemaMigrator migrator, int lastVersion)
      throws Exception {
    String prefix = "oracle-v" + lastVersion;
    Path legacy = Files.createDirectory(resources.resolve(prefix));
    for (var script : migrator.discoverMigrations()) {
      if (Integer.parseInt(script.version()) > lastVersion) break;
      Files.writeString(legacy.resolve(Path.of(script.resourceName()).getFileName()), script.sql());
    }
    Thread thread = Thread.currentThread();
    ClassLoader original = thread.getContextClassLoader();
    try (var loader = new URLClassLoader(new URL[] {resources.toUri().toURL()}, original)) {
      thread.setContextClassLoader(loader);
      var baseline = new SchemaMigrator(dataSource(), dialect(), prefix).migrate();
      assertEquals(lastVersion, baseline.appliedCount());
    } finally {
      thread.setContextClassLoader(original);
    }
  }

  /** Oracle commits each DDL statement, so the migration can stop after any of its steps. */
  @ParameterizedTest
  @ValueSource(ints = {1, 2, 3, 4})
  void v029ContinuesAfterEachStepItCanStopAt(int finishedSteps, @TempDir Path resources)
      throws Exception {
    resetDatabase();
    String version = migrateUpToArchiveTags(resources);
    insertArchivedTags(1, null);
    insertArchivedTags(2, "billing,Café");
    insertArchivedTags(3, "界".repeat(512));
    insertManyArchivedTags();
    var expected = archivedTags();
    var steps =
        List.of(
            "ALTER TABLE scheduler_job_archive RENAME COLUMN tags TO tags_before_v029",
            "ALTER TABLE scheduler_job_archive ADD (tags CLOB)",
            """
            UPDATE scheduler_job_archive SET tags = tags_before_v029
            WHERE archive_id <= HEXTORAW(LPAD('2', 32, '0'))
            """,
            "UPDATE scheduler_job_archive SET tags = tags_before_v029");
    try (var connection = newJdbcConnection();
        var statement = connection.createStatement()) {
      for (String step : steps.subList(0, finishedSteps)) statement.execute(step);
    }
    if (finishedSteps > 1) {
      // A node can already archive jobs into the new column.
      insertArchivedTags(Integer.MAX_VALUE, "archived,meanwhile");
      expected.add("archived,meanwhile");
    }

    var migrator = newMigrator();
    assertEquals(version, migrator.migrate().applied().get(0).version());

    assertEquals(expected, archivedTags());
    assertNoOldArchiveTagsColumn();
    assertEquals(0, migrator.migrate().appliedCount());
  }

  @Test
  void v029LosesNoTagsOfNodesThatArchiveMeanwhile(@TempDir Path resources) throws Exception {
    resetDatabase();
    migrateUpToArchiveTags(resources);
    insertManyArchivedTags();
    var expected = archivedTags();
    var pool = Executors.newSingleThreadExecutor();
    try (var node = newJdbcConnection();
        var statement = node.createStatement()) {
      node.setAutoCommit(false);
      statement.executeUpdate(
          """
          INSERT INTO scheduler_job_archive (archive_id, original_job_id, final_status, job_type,
            priority, original_scheduled_time, original_created_at, archived_at, tags)
          VALUES (HEXTORAW(LPAD('F0000', 32, '0')), HEXTORAW(LPAD('F0000', 32, '0')), 'SUCCEEDED',
            'SINGLE', 2, SYSTIMESTAMP, SYSTIMESTAMP, SYSTIMESTAMP, 'open transaction')
          """);
      var migration = pool.submit(() -> newMigrator().migrate());
      assertThrows(TimeoutException.class, () -> migration.get(3, TimeUnit.SECONDS));
      node.commit();
      expected.add("open transaction");
      for (int id = 0xF0001; !migration.isDone(); id++) {
        try {
          insertArchivedTags(id, "node," + id);
          expected.add("node," + id);
        } catch (SQLException e) {
          // The column is missing for a moment. The job then stays in the job table.
          assertEquals(904, e.getErrorCode());
        }
      }
      migration.get();
    } finally {
      pool.shutdownNow();
    }

    assertEquals(expected, archivedTags());
    assertNoOldArchiveTagsColumn();
  }

  @Test
  @Timeout(120)
  void v029KeepsTagsThatANodeArchivesDuringTheCopy(@TempDir Path resources) throws Exception {
    resetDatabase();
    migrateUpToArchiveTags(resources);
    insertManyArchivedTags();
    var expected = archivedTags();
    var pool = Executors.newSingleThreadExecutor();
    try (var connection = newJdbcConnection();
        var statement = connection.createStatement()) {
      statement.execute("ALTER TABLE scheduler_job_archive RENAME COLUMN tags TO tags_before_v029");
      statement.execute("ALTER TABLE scheduler_job_archive ADD (tags CLOB)");
      connection.setAutoCommit(false);
      // This row is in the second part, so the copy stops after its first part.
      assertEquals(
          1,
          statement.executeUpdate(
              """
              UPDATE scheduler_job_archive SET priority = priority
              WHERE tags_before_v029 = 'tag-7000'
              """));
      var migration = pool.submit(() -> newMigrator().migrate());
      while (archivedTags().get(0) == null) {
        assertFalse(migration.isDone());
        Thread.sleep(100);
      }
      insertArchivedTags(0xF0000, "archived,meanwhile");
      expected.add("archived,meanwhile");
      assertFalse(migration.isDone());
      connection.commit();
      migration.get();
    } finally {
      pool.shutdownNow();
    }

    assertEquals(expected, archivedTags());
    assertNoOldArchiveTagsColumn();
  }

  @Test
  void v029ChangesTheArchiveOfTheCurrentSchema(@TempDir Path resources) throws Exception {
    resetDatabase();
    String version = migrateUpToArchiveTags(resources);
    insertArchivedTags(1, "billing,Café");

    var result = new SchemaMigrator(administrator(), dialect()).migrate();

    assertEquals(version, result.applied().get(0).version());
    assertEquals(List.of("billing,Café"), archivedTags());
    assertNoOldArchiveTagsColumn();
  }

  @ParameterizedTest
  @ValueSource(strings = {"batch child run time", "job log encryption"})
  void addedColumnsAreFoundInTheCurrentSchema(String description) throws Exception {
    resetDatabase();
    newMigrator().migrate();
    // The columns exist but the version is not recorded, as after an interrupted migration.
    try (var connection = newJdbcConnection();
        var pending =
            connection.prepareStatement(
                "DELETE FROM ratchet_schema_version WHERE description = ?")) {
      pending.setString(1, description);
      assertEquals(1, pending.executeUpdate());
    }

    assertEquals(1, new SchemaMigrator(administrator(), dialect()).migrate().appliedCount());
  }

  @Test
  void administratorCreatesTheSameSchemaAsTheOwner() throws Exception {
    resetDatabase();
    newMigrator().migrate();
    List<String> expected = schemaObjects();
    resetDatabase();

    var migrator = new SchemaMigrator(administrator(), dialect());
    assertEquals(migrator.discoverMigrations().size(), migrator.migrate().appliedCount());

    assertEquals(expected, schemaObjects());
  }

  @Test
  void administratorMigratesConsolidatedSchemaWithoutLedgerRows() throws Exception {
    resetDatabase();
    ScriptUtils.runInitScript(new JdbcDatabaseDelegate(CONTAINER, ""), "ddl/oracle-schema.sql");

    var migrator = new SchemaMigrator(administrator(), dialect());
    assertEquals(migrator.discoverMigrations().size(), migrator.migrate().appliedCount());
  }

  /** Lists the columns, indexes and named constraints of the Ratchet schema. */
  private List<String> schemaObjects() throws SQLException {
    List<String> objects = new ArrayList<>();
    try (var connection = newJdbcConnection();
        var statement = connection.createStatement();
        var rows =
            statement.executeQuery(
                """
                SELECT 'column ' || table_name || '.' || column_name || ' ' || data_type
                    || ' ' || nullable AS name FROM user_tab_columns
                UNION ALL
                SELECT 'index ' || index_name || ' ' || column_position || ' ' || column_name
                  FROM user_ind_columns
                 WHERE index_name NOT LIKE 'SYS\\_%' ESCAPE '\\' AND column_name NOT LIKE 'SYS\\_%' ESCAPE '\\'
                UNION ALL
                SELECT 'constraint ' || table_name || '.' || constraint_name FROM user_constraints
                 WHERE generated = 'USER NAME'
                ORDER BY name
                """)) {
      while (rows.next()) {
        objects.add(rows.getString(1));
      }
    }
    return objects;
  }

  /** Connects as another user and selects the Ratchet schema. */
  private static DataSource administrator() throws SQLException {
    var administrator = mock(DataSource.class);
    when(administrator.getConnection())
        .thenAnswer(
            ignored -> {
              var connection =
                  DriverManager.getConnection(
                      CONTAINER.getJdbcUrl(), "system", CONTAINER.getPassword());
              try (var statement = connection.createStatement()) {
                statement.execute("ALTER SESSION SET CURRENT_SCHEMA = " + CONTAINER.getUsername());
              }
              return connection;
            });
    return administrator;
  }

  /** Adds more rows than the migration copies in one part, every third one without tags. */
  private void insertManyArchivedTags() throws SQLException {
    try (var connection = newJdbcConnection();
        var statement = connection.createStatement()) {
      statement.executeUpdate(
          """
          INSERT INTO scheduler_job_archive (archive_id, original_job_id, final_status, job_type,
            priority, original_scheduled_time, original_created_at, archived_at, tags)
          SELECT HEXTORAW(LPAD(TO_CHAR(4096 + LEVEL, 'FMXXXXXX'), 32, '0')), SYS_GUID(),
            'SUCCEEDED', 'SINGLE', 2, SYSTIMESTAMP, SYSTIMESTAMP, SYSTIMESTAMP,
            CASE WHEN MOD(LEVEL, 3) > 0 THEN 'tag-' || LEVEL END
          FROM dual CONNECT BY LEVEL <= 12000
          """);
    }
  }

  private void assertNoOldArchiveTagsColumn() throws SQLException {
    try (var connection = newJdbcConnection();
        var statement = connection.createStatement();
        var columns =
            statement.executeQuery(
                """
                SELECT column_name, data_type FROM user_tab_columns
                WHERE table_name = 'SCHEDULER_JOB_ARCHIVE' AND column_name LIKE 'TAGS%'
                """)) {
      assertTrue(columns.next());
      assertEquals("TAGS CLOB", columns.getString(1) + " " + columns.getString(2));
      assertFalse(columns.next());
    }
  }

  @Test
  void migratesConsolidatedSchemaWithoutLedgerRows() throws Exception {
    resetDatabase();
    ScriptUtils.runInitScript(new JdbcDatabaseDelegate(CONTAINER, ""), "ddl/oracle-schema.sql");
    String tags = "Café,東京,".repeat(600);
    insertArchivedTags(1, tags);
    SchemaMigrator migrator = newMigrator();

    assertEquals(migrator.discoverMigrations().size(), migrator.migrate().appliedCount());

    assertEquals(List.of(tags), archivedTags());
    assertNoOldArchiveTagsColumn();
    assertSchemaVersionRowsMatch(migrator.discoverMigrations());
    try (var connection = newJdbcConnection()) {
      OracleSchedulerKeyWidths.assertWidths(connection, "C");
    }
    assertEquals(0, migrator.migrate().appliedCount());
  }

  @Test
  void customScriptFolderKeepsLongTagsOfConsolidatedSchema(@TempDir Path resources)
      throws Exception {
    resetDatabase();
    ScriptUtils.runInitScript(new JdbcDatabaseDelegate(CONTAINER, ""), "ddl/oracle-schema.sql");
    String tags = "Café,東京,".repeat(600);
    insertArchivedTags(1, tags);

    migrateUpToArchiveTags(resources);

    assertEquals(List.of(tags), archivedTags());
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
