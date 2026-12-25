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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.mysql.cj.jdbc.MysqlDataSource;
import java.io.IOException;
import java.io.InputStream;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.mysql.MySQLContainer;
import run.ratchet.store.migration.SchemaMigrationDialect;
import run.ratchet.store.migration.SchemaMigrationException;
import run.ratchet.store.migration.SchemaMigrator;
import run.ratchet.store.sql.SqlDialectCodec;
import run.ratchet.tck.store.AbstractSchemaMigratorContract;
import run.ratchet.tck.store.JdbcDriverDataSource;

/**
 * Runs {@link SchemaMigrator} against a virgin MySQL Testcontainer (no init script). Verifies that
 * the migrator brings the schema up from empty, is idempotent on re-run, and converges under the
 * advisory {@code GET_LOCK} when two threads race.
 */
class MysqlSchemaMigratorIT extends AbstractSchemaMigratorContract {

  @SuppressWarnings({"resource", "rawtypes"})
  private static final MySQLContainer CONTAINER =
      new MySQLContainer("mysql:8.0.36")
          .withDatabaseName("ratchet_migrator_it")
          .withUsername("ratchet")
          .withPassword("ratchet")
          .withUrlParam("connectionTimeZone", "UTC")
          .withUrlParam("serverTimezone", "UTC")
          .withUrlParam("allowMultiQueries", "true");

  @BeforeAll
  static void start() {
    CONTAINER.start();
  }

  @AfterAll
  static void stop() {
    CONTAINER.stop();
  }

  @Test
  void migratedPrincipalAndExtensionColumnsHaveBinaryCollations() throws Exception {
    resetDatabase();
    newMigrator().migrate();
    try (var connection = newJdbcConnection();
        var statement = connection.createStatement();
        var rows =
            statement.executeQuery(
                """
                SELECT collation_name FROM information_schema.columns
                WHERE table_schema = DATABASE()
                  AND ((column_name = 'caller_principal'
                           AND table_name IN ('scheduler_job', 'scheduler_recurring_job', 'scheduler_recurring_job_archive'))
                    OR (table_name = 'scheduler_job_properties' AND column_name IN ('property_key', 'value'))
                    OR (table_name = 'scheduler_job_extension_state' AND column_name = 'namespace'))
                """)) {
      int count = 0;
      while (rows.next()) {
        String collation = rows.getString(1);
        assertEquals("utf8mb4_bin", collation);
        count++;
      }
      assertEquals(6, count);
    }
  }

  @Override
  protected DataSource dataSource() {
    return new JdbcDriverDataSource(
        CONTAINER.getJdbcUrl(), CONTAINER.getUsername(), CONTAINER.getPassword());
  }

  @Override
  protected SchemaMigrationDialect dialect() {
    return new MysqlSchemaMigrationDialect();
  }

  @Override
  protected Object storedId(UUID id) {
    return SqlDialectCodec.MYSQL.uuid(id);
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

  private void installRecordedMigration(SchemaMigrator.MigrationScript script) throws Exception {
    try (Connection connection = newJdbcConnection()) {
      executeSqlScript(connection, script.sql());
      try (PreparedStatement statement =
          connection.prepareStatement(dialect().recordVersionSql())) {
        statement.setString(1, script.version());
        statement.setString(2, script.description());
        statement.setString(3, script.checksum());
        statement.executeUpdate();
      }
    }
  }

  private void installConsolidatedSchema() throws Exception {
    String resourceName = "ddl/mysql-schema.sql";
    try (Connection connection = newJdbcConnection()) {
      executeSqlScript(connection, readClasspathResource(resourceName));
    }
  }

  private static void executeSqlScript(Connection connection, String sql) throws SQLException {
    try (Statement statement = connection.createStatement()) {
      statement.execute(sql);
    }
  }

  private static String readClasspathResource(String resourceName) throws IOException {
    ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
    try (InputStream input = classLoader.getResourceAsStream(resourceName)) {
      if (input == null) {
        throw new IOException("Missing classpath resource " + resourceName);
      }
      return new String(input.readAllBytes(), StandardCharsets.UTF_8);
    }
  }

  private boolean columnExists(String tableName, String columnName) throws SQLException {
    try (Connection connection = newJdbcConnection();
        ResultSet columns =
            connection.getMetaData().getColumns(null, null, tableName, columnName)) {
      return columns.next();
    }
  }

  private void assertExtensionSchemaExists() throws SQLException {
    assertTrue(tableExists("scheduler_job_properties"));
    assertTrue(tableExists("scheduler_job_extension_state"));
    assertTrue(columnExists("scheduler_job_archive", "properties"));
    assertTrue(columnExists("scheduler_job_archive", "extension_state"));
  }

  private void assertWaiterIndexOrder() throws SQLException {
    try (Connection c = newJdbcConnection();
        Statement statement = c.createStatement();
        ResultSet rows =
            statement.executeQuery(
                """
            SELECT GROUP_CONCAT(CONCAT(column_name, ':', collation) ORDER BY seq_in_index)
            FROM information_schema.statistics
            WHERE table_schema = DATABASE() AND table_name = 'scheduler_resource_waiter'
              AND index_name = 'idx_resource_waiter_order'
            """)) {
      assertTrue(rows.next());
      assertEquals("resource_name:A,priority:D,wait_since:A,job_id:A", rows.getString(1));
    }
  }

  private static List<String> versions(List<SchemaMigrator.MigrationScript> scripts) {
    return scripts.stream().map(SchemaMigrator.MigrationScript::version).toList();
  }

  @Override
  protected Connection newJdbcConnection() throws SQLException {
    return DriverManager.getConnection(
        CONTAINER.getJdbcUrl(), CONTAINER.getUsername(), CONTAINER.getPassword());
  }

  @Override
  protected void resetDatabase() throws SQLException {
    try (Connection c = newJdbcConnection();
        Statement s = c.createStatement()) {
      s.execute("DROP DATABASE " + CONTAINER.getDatabaseName());
      s.execute("CREATE DATABASE " + CONTAINER.getDatabaseName());
    }
  }

  @Test
  void validatesMigratedSchemaWhenBackslashEscapesAreDisabled() throws Exception {
    resetDatabase();
    var dataSource = new MysqlDataSource();
    dataSource.setURL(CONTAINER.getJdbcUrl());
    dataSource.setUser(CONTAINER.getUsername());
    dataSource.setPassword(CONTAINER.getPassword());
    dataSource.setSessionVariables("sql_mode='NO_BACKSLASH_ESCAPES'");
    try (Connection connection = dataSource.getConnection();
        Statement statement = connection.createStatement();
        ResultSet modes = statement.executeQuery("SELECT @@session.sql_mode")) {
      assertTrue(modes.next());
      assertTrue(List.of(modes.getString(1).split(",")).contains("NO_BACKSLASH_ESCAPES"));
    }

    SchemaMigrator migrator = new SchemaMigrator(dataSource, dialect());
    SchemaMigrator.MigrationResult migrated = migrator.migrate();
    assertTrue(migrated.appliedCount() > 0);
    assertEquals(migrated.applied().size(), migrator.validate().validated().size());
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "DROP INDEX uq_execution_job_claim, ADD INDEX uq_execution_job_claim (job_id, claim_seq)",
        "ALTER INDEX uq_execution_job_claim INVISIBLE"
      })
  void migrationAndValidationRejectUnusableExecutionClaimIndex(String alterIndex) throws Exception {
    resetDatabase();
    var migrator = newMigrator();
    migrator.migrate();
    try (var connection = newJdbcConnection();
        var statement = connection.createStatement()) {
      statement.executeUpdate("ALTER TABLE scheduler_job_execution " + alterIndex);
    }
    var failure = assertThrows(SchemaMigrationException.class, migrator::validate);
    assertTrue(failure.getMessage().contains("visible unique index on (job_id, claim_seq)"));

    try (var connection = newJdbcConnection();
        var statement = connection.createStatement()) {
      statement.executeUpdate("DELETE FROM ratchet_schema_version WHERE version >= '029'");
      statement.executeUpdate(
          "DELETE FROM ratchet_upgrade_check WHERE check_name = 'normalize-job-tags-v2'");
    }
    var migrationFailure = assertThrows(SQLException.class, migrator::migrate);
    assertEquals(1061, migrationFailure.getErrorCode(), "duplicate index name");
    assertSchemaVersionRowsMatch(
        migrator.discoverMigrations().stream()
            .takeWhile(script -> !script.version().equals("029"))
            .toList());

    try (var connection = newJdbcConnection();
        var statement = connection.createStatement()) {
      statement.executeUpdate(
          "ALTER TABLE scheduler_job_execution DROP INDEX uq_execution_job_claim");
    }
    assertEquals(
        List.of("029", "030", "031", "032", "033", "034", "035"),
        versions(migrator.migrate().applied()));
    assertEquals(0, migrator.migrate().appliedCount());
  }

  @Test
  void validatesLowercaseCatalogMetadataForMixedCaseJdbcUrl() throws Exception {
    try (MySQLContainer lowerCaseCatalogContainer =
        new MySQLContainer("mysql:8.0.36")
            .withDatabaseName("ratchetdb")
            .withUsername("ratchet")
            .withPassword("ratchet")
            .withCommand("--lower_case_table_names=1")
            .withUrlParam("connectionTimeZone", "UTC")
            .withUrlParam("serverTimezone", "UTC")
            .withUrlParam("allowMultiQueries", "true")) {
      lowerCaseCatalogContainer.start();
      String lowerCaseUrl = lowerCaseCatalogContainer.getJdbcUrl();
      String mixedCaseUrl =
          lowerCaseUrl.replace("/" + lowerCaseCatalogContainer.getDatabaseName(), "/RatchetDB");
      var dataSource = new MysqlDataSource();
      dataSource.setURL(mixedCaseUrl);
      dataSource.setUser(lowerCaseCatalogContainer.getUsername());
      dataSource.setPassword(lowerCaseCatalogContainer.getPassword());
      try (Connection connection = dataSource.getConnection();
          Statement statement = connection.createStatement();
          ResultSet lowerCaseSetting = statement.executeQuery("SELECT @@lower_case_table_names")) {
        assertEquals("RatchetDB", connection.getCatalog());
        assertTrue(connection.getMetaData().storesLowerCaseIdentifiers());
        assertTrue(lowerCaseSetting.next());
        assertEquals(1, lowerCaseSetting.getInt(1));
      }

      SchemaMigrator migrator = new SchemaMigrator(dataSource, new MysqlSchemaMigrationDialect());
      SchemaMigrator.MigrationResult migrated = migrator.migrate();
      assertTrue(migrated.appliedCount() > 0);
      try (Connection connection = dataSource.getConnection();
          ResultSet tables =
              connection
                  .getMetaData()
                  .getTables(connection.getCatalog(), null, "scheduler_job", null)) {
        assertTrue(tables.next());
        assertEquals("ratchetdb", tables.getString("TABLE_CAT"));
      }
      assertEquals(migrated.applied().size(), migrator.validate().validated().size());
    }
  }

  @Test
  void rejectsPreviouslyAppliedMigrationWithDifferentChecksum() throws Exception {
    resetDatabase();

    SchemaMigrator.MigrationResult first =
        new SchemaMigrator(dataSource(), new MysqlSchemaMigrationDialect()).migrate();
    assertTrue(first.appliedCount() > 0, "expected at least one migration applied");

    String firstVersion = first.applied().get(0).version();
    corruptRecordedChecksum(firstVersion);

    SchemaMigrationException ex =
        assertThrows(
            SchemaMigrationException.class,
            () -> new SchemaMigrator(dataSource(), new MysqlSchemaMigrationDialect()).migrate());
    assertTrue(ex.getMessage().contains("Checksum mismatch"), () -> "got: " + ex.getMessage());
    assertTrue(ex.getMessage().contains(firstVersion), () -> "got: " + ex.getMessage());
  }

  @Test
  void upgradesReleasedV001LedgerToCurrentSchema() throws Exception {
    resetDatabase();
    SchemaMigrator migrator = newMigrator();
    SchemaMigrator.MigrationScript releasedV001 = migrator.discoverMigrations().get(0);
    assertEquals(
        "0b339e555cddc589c0844184a04e2eff8f803bc7d1ef18a695b02dacb1224112",
        releasedV001.checksum());
    installRecordedMigration(releasedV001);
    try (Connection c = newJdbcConnection();
        Statement statement = c.createStatement()) {
      statement.executeUpdate(
          "INSERT INTO scheduler_job (job_id, job_type, payload, idempotency_key, created_at)"
              + " VALUES (UNHEX('00112233445566778899aabbccddeeff'), 'SINGLE', '{}',"
              + " 'pre-upgrade-key', CURRENT_TIMESTAMP)");
    }

    SchemaMigrator.MigrationResult result = migrator.migrate();

    assertEquals(
        List.of(
            "002", "003", "004", "005", "006", "007", "008", "009", "010", "011", "012", "013",
            "014", "015", "016", "017", "018", "019", "020", "021", "022", "023", "024", "025",
            "026", "027", "028", "029", "030", "031", "032", "033", "034", "035"),
        versions(result.applied()));
    assertEquals(List.of("001"), versions(result.skipped()));
    try (Connection c = newJdbcConnection();
        Statement statement = c.createStatement();
        var rows =
            statement.executeQuery(
                "SELECT COUNT(*) FROM scheduler_idempotency_key WHERE idempotency_key ="
                    + " 'pre-upgrade-key' AND original_job_id ="
                    + " UNHEX('00112233445566778899aabbccddeeff')")) {
      rows.next();
      assertEquals(1, rows.getInt(1));
    }
    installConsolidatedSchema();
    assertWaiterIndexOrder();
    assertExtensionSchemaExists();
    assertMediumtextColumns();
    assertSchemaVersionRowsMatch(migrator.discoverMigrations());
  }

  @Test
  void upgradesPopulatedV025ToV026(@TempDir Path resources) throws Exception {
    resetDatabase();
    SchemaMigrator migrator = newMigrator();
    var scripts = migrator.discoverMigrations();
    var released = scripts.stream().limit(25).toList();
    migrateReleasedV025(resources, released);
    assertSchemaVersionRowsMatch(released);
    assertFalse(tableExists("scheduler_job_tag_guard"));

    try (var connection = newJdbcConnection();
        var statement = connection.createStatement()) {
      statement.executeUpdate(
          """
          INSERT INTO scheduler_job (job_id, job_type, payload, idempotency_key, created_at)
          VALUES (UNHEX('00112233445566778899aabbccddeeff'), 'SINGLE', '{}', 'pre-guard-key', NOW(6))
          """);
      statement.executeUpdate(
          """
          INSERT INTO scheduler_job_queue (job_id, job_type, scheduled_time, updated_at)
          VALUES (UNHEX('00112233445566778899aabbccddeeff'), 'SINGLE', NOW(6), NOW(6))
          """);
      statement.executeUpdate(
          """
          INSERT INTO scheduler_job_tag (job_id, tag)
          VALUES (UNHEX('00112233445566778899aabbccddeeff'), 'reporting')
          """);
      statement.executeUpdate(
          """
          INSERT INTO scheduler_job_execution (id, job_id, attempt, node_id, started_at)
          VALUES (UNHEX('10112233445566778899aabbccddeeff'),
                  UNHEX('00112233445566778899aabbccddeeff'), 1, 'worker', NOW(6)),
                 (UNHEX('20112233445566778899aabbccddeeff'),
                  UNHEX('00112233445566778899aabbccddeeff'), 2, 'worker', NOW(6))
          """);
    }

    var upgrade = migrator.migrate();
    assertEquals(
        List.of("026", "027", "028", "029", "030", "031", "032", "033", "034", "035"),
        versions(upgrade.applied()));
    assertEquals(versions(released), versions(upgrade.skipped()));
    assertSchemaVersionRowsMatch(scripts);
    assertEquals(scripts.size(), migrator.validate().validated().size());
    assertEquals(0, migrator.migrate().appliedCount());

    try (var connection = newJdbcConnection();
        var statement = connection.createStatement()) {
      try (var rows =
          statement.executeQuery(
              "SELECT COUNT(*), COUNT(claim_seq) FROM scheduler_job_execution")) {
        assertTrue(rows.next());
        assertEquals(2, rows.getInt(1));
        assertEquals(0, rows.getInt(2));
      }
      try (var rows = statement.executeQuery("SELECT COUNT(*) FROM scheduler_job_tag_guard")) {
        assertTrue(rows.next());
        assertEquals(65_536L, rows.getLong(1));
      }
      try (var rows =
          statement.executeQuery(
              """
              SELECT j.idempotency_key, q.status, t.tag
              FROM scheduler_job j
              JOIN scheduler_job_queue q ON q.job_id = j.job_id
              JOIN scheduler_job_tag t ON t.job_id = j.job_id
              WHERE j.job_id = UNHEX('00112233445566778899aabbccddeeff')
              """)) {
        assertTrue(rows.next());
        assertEquals("pre-guard-key", rows.getString(1));
        assertEquals("PENDING", rows.getString(2));
        assertEquals("reporting", rows.getString(3));
        assertFalse(rows.next());
      }
    }
  }

  private void migrateReleasedV025(Path resources, List<SchemaMigrator.MigrationScript> released)
      throws Exception {
    String prefix = "mysql-v025";
    Path directory = Files.createDirectory(resources.resolve(prefix));
    var fileNames = new StringBuilder();
    var manifest = new StringBuilder();
    for (var script : released) {
      String fileName = Path.of(script.resourceName()).getFileName().toString();
      Files.writeString(directory.resolve(fileName), script.sql());
      fileNames.append(fileName).append('\n');
      manifest.append(fileName).append(' ').append(script.checksum()).append('\n');
    }
    // SHA-256 of the v0.6.1 index order, one "filename SHA-256" line per SQL resource.
    assertEquals(
        "9772348cfa7faea7c3c20260dd21fbc345e1dd15bb0428befdb66db3bed57d2f",
        HexFormat.of()
            .formatHex(
                MessageDigest.getInstance("SHA-256")
                    .digest(manifest.toString().getBytes(StandardCharsets.UTF_8))));

    Files.writeString(directory.resolve("index.txt"), fileNames);
    Thread thread = Thread.currentThread();
    ClassLoader original = thread.getContextClassLoader();
    try (var loader = new URLClassLoader(new URL[] {resources.toUri().toURL()}, original)) {
      thread.setContextClassLoader(loader);
      var baseline = new SchemaMigrator(dataSource(), dialect(), prefix).migrate();
      assertEquals(versions(released), versions(baseline.applied()));
      assertEquals(0, baseline.skippedCount());
    } finally {
      thread.setContextClassLoader(original);
    }
  }

  @Test
  void migratesConsolidatedSchemaWithoutLedgerRows() throws Exception {
    resetDatabase();
    installConsolidatedSchema();
    installConsolidatedSchema();
    assertWaiterIndexOrder();
    assertPriorityColumns("int");
    SchemaMigrator migrator = newMigrator();

    SchemaMigrator.MigrationResult result = migrator.migrate();

    assertEquals(
        List.of(
            "001", "002", "003", "004", "005", "006", "007", "008", "009", "010", "011", "012",
            "013", "014", "015", "016", "017", "018", "019", "020", "021", "022", "023", "024",
            "025", "026", "027", "028", "029", "030", "031", "032", "033", "034", "035"),
        versions(result.applied()));
    assertEquals(List.of(), result.skipped());
    assertExtensionSchemaExists();
    assertMediumtextColumns();
    assertSchemaVersionRowsMatch(migrator.discoverMigrations());
  }

  @Test
  void preservesLongArchiveTagsWhenAdoptingConsolidatedSchema() throws Exception {
    resetDatabase();
    installConsolidatedSchema();
    assertArchiveTagsSurviveMigration(dataSource());
  }

  @Test
  void customScriptFolderKeepsLongTagsOfConsolidatedSchema(@TempDir Path resources)
      throws Exception {
    resetDatabase();
    installConsolidatedSchema();
    String tags = "Café,東京,".repeat(600);
    insertArchivedTags(1, tags);

    migrateUpToArchiveTags(resources);

    assertEquals(List.of(tags), archivedTags());
  }

  static void assertArchiveTagsSurviveMigration(DataSource dataSource) throws Exception {
    String tags = "Café,東京,".repeat(100);
    try (var connection = dataSource.getConnection();
        var insert =
            connection.prepareStatement(
                """
                INSERT INTO scheduler_job_archive
                  (archive_id, original_job_id, final_status, job_type, priority, max_retries,
                   backoff_policy, original_scheduled_time, original_created_at, archived_at, tags)
                VALUES (0x01, 0x02, 'SUCCEEDED', 'SINGLE', 2, 0, 'NONE',
                        CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, ?)
                """)) {
      insert.setString(1, tags);
      insert.executeUpdate();
    }

    var migrator = new SchemaMigrator(dataSource, new MysqlSchemaMigrationDialect());
    var scripts = migrator.discoverMigrations();
    assertEquals(scripts.size(), migrator.migrate().appliedCount());
    assertEquals(scripts, migrator.validate().validated());
    try (var connection = dataSource.getConnection();
        var statement = connection.createStatement()) {
      try (var rows = statement.executeQuery("SELECT tags FROM scheduler_job_archive")) {
        assertTrue(rows.next());
        assertEquals(tags, rows.getString(1));
      }
      try (var columns =
          statement.executeQuery(
              """
              SELECT data_type, collation_name FROM information_schema.columns
              WHERE table_schema = DATABASE() AND table_name = 'scheduler_job_archive'
                AND column_name = 'tags'
              """)) {
        assertTrue(columns.next());
        assertEquals("mediumtext", columns.getString(1));
        assertEquals("utf8mb4_bin", columns.getString(2));
      }
    }
  }

  @Test
  void migratesLegacyResourceReferencesBeforeEnablingBinaryComparison() throws Exception {
    resetDatabase();
    SchemaMigrator migrator = newMigrator();
    // Install the released migrations and their checksums, leaving V021 to the migrator.
    for (var script : migrator.discoverMigrations()) {
      if (script.version().equals("021")) break;
      installRecordedMigration(script);
    }

    String jobId = "UNHEX('00112233445566778899aabbccddeeff')";
    try (Connection connection = newJdbcConnection();
        Statement statement = connection.createStatement()) {
      statement.executeUpdate(
          "INSERT INTO scheduler_resource_limit (resource_name, max_concurrent) VALUES ('GPU', 2)");
      statement.executeUpdate(
          "INSERT INTO scheduler_job (job_id, job_type, payload, idempotency_key, created_at,"
              + " resource_name) VALUES ("
              + jobId
              + ", 'SINGLE', '{}', 'resource-job', NOW(), 'gpu')");
      statement.executeUpdate(
          "INSERT INTO scheduler_recurring_job (id, cron_expr, next_fire, payload, created_at,"
              + " resource_name) VALUES ("
              + jobId
              + ", '* * * * *', NOW(), '{}', NOW(), 'Gpu')");
      statement.executeUpdate(
          "INSERT INTO scheduler_resource_waiter (job_id, resource_name, priority, wait_since,"
              + " lease_until) VALUES ("
              + jobId
              + ", 'gpu', 0, NOW(), NOW())");
      statement.executeUpdate(
          "INSERT INTO scheduler_resource_permit (id, resource_name, job_id, node_id, acquired_at)"
              + " VALUES ("
              + jobId
              + ", 'gpu', "
              + jobId
              + ", 'node', NOW())");
      statement.executeUpdate(
          "INSERT INTO scheduler_resource_permit (id, resource_name, job_id, node_id, acquired_at)"
              + " VALUES (UNHEX('10112233445566778899aabbccddeeff'), 'GPU', "
              + jobId
              + ", 'node', NOW())");
    }

    assertEquals(
        List.of(
            "021", "022", "023", "024", "025", "026", "027", "028", "029", "030", "031", "032",
            "033", "034", "035"),
        versions(migrator.migrate().applied()));
    try (Connection connection = newJdbcConnection();
        Statement statement = connection.createStatement()) {
      for (String table :
          List.of("scheduler_job", "scheduler_recurring_job", "scheduler_resource_waiter")) {
        try (ResultSet rows = statement.executeQuery("SELECT resource_name FROM " + table)) {
          assertTrue(rows.next(), table);
          assertEquals("GPU", rows.getString(1), table);
        }
      }
      try (ResultSet rows =
          statement.executeQuery("SELECT resource_name FROM scheduler_resource_permit")) {
        assertTrue(rows.next());
        assertEquals("GPU", rows.getString(1));
        assertFalse(rows.next());
      }
    }
    assertEquals(0, migrator.migrate().appliedCount());
  }

  @Test
  void migratedLockNamesUseThePrimaryIndex() throws Exception {
    resetDatabase();
    newMigrator().migrate();
    try (Connection connection = newJdbcConnection();
        Statement insert = connection.createStatement();
        PreparedStatement plan =
            connection.prepareStatement(
                "EXPLAIN SELECT owner_node FROM scheduler_lock WHERE lock_name = ?")) {
      insert.executeUpdate(
          "INSERT INTO scheduler_lock (lock_name, owner_node, locked_at, expires_at)"
              + " VALUES ('lock-a', 'node-a', NOW(6), NOW(6)),"
              + " ('lock-ā', 'node-b', NOW(6), NOW(6))");
      plan.setString(1, "lock-ā");
      try (ResultSet rows = plan.executeQuery()) {
        assertTrue(rows.next());
        assertEquals("PRIMARY", rows.getString("key"));
      }
    }
  }

  @Test
  void widensLegacyPriorityColumnsAndPreservesValues() throws Exception {
    resetDatabase();
    SchemaMigrator migrator = newMigrator();
    installRecordedMigration(migrator.discoverMigrations().get(0));
    assertPriorityColumns("tinyint");
    try (Connection connection = newJdbcConnection();
        Statement statement = connection.createStatement()) {
      for (int priority = 0; priority <= 4; priority++) {
        String id = "UNHEX(LPAD('" + priority + "', 32, '0'))";
        statement.executeUpdate(
            "INSERT INTO scheduler_recurring_job"
                + " (id, priority, cron_expr, next_fire, payload, created_at) VALUES ("
                + id
                + ", "
                + priority
                + ", '* * * * *', NOW(), '{}', NOW())");
        statement.executeUpdate(
            "INSERT INTO scheduler_job"
                + " (job_id, job_type, priority, payload, idempotency_key, created_at) VALUES ("
                + id
                + ", 'SINGLE', "
                + priority
                + ", '{}', 'priority-"
                + priority
                + "', NOW())");
        statement.executeUpdate(
            "INSERT INTO scheduler_job_queue"
                + " (job_id, job_type, priority, scheduled_time, updated_at) VALUES ("
                + id
                + ", 'SINGLE', "
                + priority
                + ", NOW(), NOW())");
        statement.executeUpdate(
            "INSERT INTO scheduler_job_archive"
                + " (archive_id, original_job_id, final_status, job_type, priority, max_retries,"
                + " backoff_policy, original_scheduled_time, original_created_at, archived_at)"
                + " VALUES ("
                + id
                + ", "
                + id
                + ", 'SUCCEEDED', 'SINGLE', "
                + priority
                + ", 0, 'NONE', NOW(), NOW(), NOW())");
      }
    }

    migrator.migrate();
    assertPriorityColumns("int");
    try (Connection connection = newJdbcConnection();
        Statement statement = connection.createStatement()) {
      for (String table : priorityTables()) {
        try (ResultSet rows =
            statement.executeQuery("SELECT priority FROM " + table + " ORDER BY priority")) {
          for (int priority = 0; priority <= 4; priority++) {
            assertTrue(rows.next(), table);
            assertEquals(priority, rows.getInt(1), table);
          }
          assertTrue(!rows.next(), table);
        }
      }
      // Exercise the SQL guards themselves, rather than only skipping a recorded migration.
      executeSqlScript(
          connection, readClasspathResource("ddl/migrations/mysql/V013__priority_int.sql"));
    }
    assertPriorityColumns("int");
    assertEquals(0, migrator.migrate().appliedCount());
  }

  private static List<String> priorityTables() {
    return List.of(
        "scheduler_recurring_job", "scheduler_job", "scheduler_job_queue", "scheduler_job_archive");
  }

  private void assertPriorityColumns(String dataType) throws SQLException {
    try (Connection connection = newJdbcConnection();
        PreparedStatement statement =
            connection.prepareStatement(
                """
                SELECT DATA_TYPE, COLUMN_TYPE, IS_NULLABLE, COLUMN_DEFAULT
                FROM information_schema.columns
                WHERE table_schema = DATABASE() AND table_name = ? AND column_name = 'priority'
                """)) {
      for (String table : priorityTables()) {
        statement.setString(1, table);
        try (ResultSet columns = statement.executeQuery()) {
          assertTrue(columns.next(), table);
          assertEquals(dataType, columns.getString(1), table);
          assertEquals(
              dataType.equals("tinyint"), columns.getString(2).contains("unsigned"), table);
          assertEquals("NO", columns.getString(3), table);
          assertEquals(
              table.equals("scheduler_job_archive") ? null : "2", columns.getString(4), table);
        }
      }
    }
  }

  private void assertMediumtextColumns() throws SQLException {
    try (Connection connection = newJdbcConnection();
        Statement statement = connection.createStatement();
        ResultSet columns =
            statement.executeQuery(
                """
                SELECT COUNT(*) FROM information_schema.columns
                WHERE table_schema = DATABASE() AND table_name LIKE 'scheduler%'
                  AND DATA_TYPE = 'text'
                """)) {
      assertTrue(columns.next());
      assertEquals(0, columns.getInt(1));
    }
    try (Connection connection = newJdbcConnection();
        PreparedStatement statement =
            connection.prepareStatement(
                """
                SELECT DATA_TYPE, IS_NULLABLE FROM information_schema.columns
                WHERE table_schema = DATABASE() AND table_name = ? AND column_name = ?
                """)) {
      assertMediumtextColumn(statement, "scheduler_job", "terminal_error", "YES");
      assertMediumtextColumn(statement, "scheduler_job_queue", "last_error", "YES");
      assertMediumtextColumn(statement, "scheduler_job_queue", "signal_payload", "YES");
      assertMediumtextColumn(statement, "scheduler_job_queue", "signal_rejection_reason", "YES");
      assertMediumtextColumn(statement, "scheduler_job_execution", "error_message", "YES");
      assertMediumtextColumn(statement, "scheduler_job_log", "message", "NO");
      assertMediumtextColumn(statement, "scheduler_job_archive", "tags", "YES");
      assertMediumtextColumn(statement, "scheduler_job_archive", "final_error", "YES");
      assertMediumtextColumn(statement, "scheduler_job_archive", "payload_summary", "YES");
      assertMediumtextColumn(
          statement, "scheduler_workflow_condition", "condition_expression", "YES");
      assertMediumtextColumn(statement, "scheduler_job_extension_state", "state", "NO");
    }
  }

  private void assertMediumtextColumn(
      PreparedStatement statement, String table, String column, String nullable)
      throws SQLException {
    statement.setString(1, table);
    statement.setString(2, column);
    try (ResultSet rows = statement.executeQuery()) {
      assertTrue(rows.next(), table + "." + column);
      assertEquals(
          table.equals("scheduler_job_log") ? "longtext" : "mediumtext",
          rows.getString(1),
          table + "." + column);
      assertEquals(nullable, rows.getString(2), table + "." + column);
    }
  }

  @Test
  void migratedSchemaUsesMediumtextForEveryTextColumn() throws Exception {
    resetDatabase();
    newMigrator().migrate();
    assertMediumtextColumns();
  }

  @Test
  void consolidatedSchemaUsesMediumtextForEveryTextColumn() throws Exception {
    resetDatabase();
    installConsolidatedSchema();
    assertMediumtextColumns();
  }

  @Test
  void textWideningMigrationIsIdempotentOnRepeat() throws Exception {
    resetDatabase();
    SchemaMigrator migrator = newMigrator();
    migrator.migrate();
    assertEquals(0, migrator.migrate().appliedCount());
    assertMediumtextColumns();
  }
}
