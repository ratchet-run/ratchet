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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import run.ratchet.store.migration.SchemaMigrationDialect;
import run.ratchet.store.migration.SchemaMigrationException;
import run.ratchet.store.migration.SchemaMigrator;

/**
 * Shared schema migrator integration contract for JDBC stores. Implementations provide only
 * dialect-specific database lifecycle plumbing; this contract owns cross-dialect migration
 * behavior.
 */
public abstract class AbstractSchemaMigratorContract {

  protected abstract DataSource dataSource();

  protected abstract SchemaMigrationDialect dialect();

  protected abstract void resetDatabase() throws Exception;

  protected abstract Connection newJdbcConnection() throws SQLException;

  /** Returns the value that this store binds in plain JDBC for a job id column. */
  protected abstract Object storedId(UUID id);

  @Test
  void normalizesAllLegacyTagOwnersAndMergesVariants() throws Exception {
    resetDatabase();
    var migrator = newMigrator();
    String version = appliedVersion(migrator.migrate(), "normalize_job_tags");
    try (Connection connection = newJdbcConnection();
        var insert =
            connection.prepareStatement(
                "INSERT INTO scheduler_job_tag (job_id, tag) VALUES (?, ?)");
        var pending =
            connection.prepareStatement("DELETE FROM ratchet_schema_version WHERE version = ?")) {
      pending.setString(1, version);
      pending.executeUpdate();
      // The table is shared by one-off jobs and recurring masters. Cross a migration page boundary.
      for (int i = 1; i <= 257; i++) {
        Object id = storedId(new UUID(0, i));
        insert.setObject(1, id);
        for (String tag : List.of(" GPU ", "gpu", "\u3000GPU\u3000", "İ", "ΟΣ", "Keep")) {
          insert.setString(2, tag);
          insert.addBatch();
        }
      }
      insert.executeBatch();
    }
    assertEquals(
        List.of(version),
        migrator.migrate().applied().stream()
            .map(SchemaMigrator.MigrationScript::version)
            .toList());
    assertEquals(0, migrator.migrate().appliedCount());
    try (Connection connection = newJdbcConnection();
        var statement = connection.createStatement();
        var rows =
            statement.executeQuery("SELECT tag, COUNT(*) FROM scheduler_job_tag GROUP BY tag")) {
      var tags = new HashSet<String>();
      while (rows.next()) {
        tags.add(rows.getString(1));
        assertEquals(257, rows.getInt(2));
      }
      assertEquals(Set.of("gpu", "\u3000gpu\u3000", "i\u0307", "ος", "keep"), tags);
    }
  }

  @Test
  void unrepresentableLegacyTagRollsBackWithoutRecordingMigration() throws Exception {
    resetDatabase();
    var migrator = newMigrator();
    String version = appliedVersion(migrator.migrate(), "normalize_job_tags");
    String legacy = dialect().id().equals("oracle") ? "   " : "İ".repeat(64);
    Object owner = storedId(new UUID(0, 1));
    try (Connection connection = newJdbcConnection();
        var insert =
            connection.prepareStatement(
                "INSERT INTO scheduler_job_tag (job_id, tag) VALUES (?, ?)");
        var pending =
            connection.prepareStatement("DELETE FROM ratchet_schema_version WHERE version = ?")) {
      pending.setString(1, version);
      pending.executeUpdate();
      insert.setObject(1, owner);
      insert.setString(2, legacy);
      insert.executeUpdate();
    }
    var failure = assertThrows(SQLException.class, migrator::migrate);
    assertTrue(failure.getMessage().contains("reconcile"), failure::getMessage);
    try (Connection connection = newJdbcConnection();
        var statement = connection.createStatement();
        var rows = statement.executeQuery("SELECT tag FROM scheduler_job_tag")) {
      assertTrue(rows.next());
      assertEquals(legacy, rows.getString(1));
    }
    assertTrue(schemaVersionRows().stream().noneMatch(row -> row.version().equals(version)));
  }

  @Test
  @ResourceLock(Resources.SYSTEM_PROPERTIES)
  void tagCutoverRefusesAliasesAndRequiresRoutingConfirmationBeforeWriting() throws Exception {
    resetDatabase();
    var migrator = newMigrator();
    String version = appliedVersion(migrator.migrate(), "strip_job_tags");
    String routingProperty = "ratchet.migration.confirm-tag-routing";
    String previous = System.getProperty(routingProperty);
    boolean supportsEmptyTags = !dialect().id().equals("oracle");
    var expected = new HashSet<>(Set.of("gpu", "\u3000gpu\u3000"));
    if (supportsEmptyTags) expected.add("");
    try {
      System.setProperty(routingProperty, "true");
      try (var connection = newJdbcConnection();
          var statement = connection.createStatement();
          var pending =
              connection.prepareStatement("DELETE FROM ratchet_schema_version WHERE version = ?");
          var insertMaster =
              connection.prepareStatement(
                  "INSERT INTO scheduler_recurring_job (id, cron_expr, next_fire, payload,"
                      + " created_at) VALUES (?, '0 0 0 * * ?', CURRENT_TIMESTAMP, '{}',"
                      + " CURRENT_TIMESTAMP)");
          var insertTag =
              connection.prepareStatement(
                  "INSERT INTO scheduler_job_tag (job_id, tag) VALUES (?, ?)")) {
        pending.setString(1, version);
        pending.executeUpdate();
        statement.executeUpdate(
            "DELETE FROM ratchet_upgrade_check WHERE check_name = 'normalize-job-tags-v2'");
        for (int i = 1; i <= 2; i++) {
          Object id = storedId(new UUID(0, i));
          insertMaster.setObject(1, id);
          insertMaster.executeUpdate();
          insertTag.setObject(1, id);
          insertTag.setString(2, i == 1 ? "gpu" : "\u3000gpu\u3000");
          insertTag.executeUpdate();
          if (i == 2 && supportsEmptyTags) {
            insertTag.setString(2, "");
            insertTag.executeUpdate();
          }
        }
      }
      assertTrue(
          assertThrows(SchemaMigrationException.class, migrator::migrate)
              .getMessage()
              .contains("would both become"));
      assertEquals(expected, liveTagSpellings());
      assertTrue(schemaVersionRows().stream().noneMatch(row -> row.version().equals(version)));
      try (var connection = newJdbcConnection();
          var statement = connection.createStatement()) {
        statement.executeUpdate("DELETE FROM scheduler_job_tag WHERE tag = 'gpu'");
      }
      expected.remove("gpu");
      System.clearProperty(routingProperty);
      assertTrue(
          assertThrows(SchemaMigrationException.class, migrator::migrate)
              .getMessage()
              .contains(routingProperty));
      assertEquals(expected, liveTagSpellings());
      assertTrue(schemaVersionRows().stream().noneMatch(row -> row.version().equals(version)));

      System.setProperty(routingProperty, "true");
      try (var connection = newJdbcConnection();
          var insert =
              connection.prepareStatement(
                  "INSERT INTO scheduler_job_tag (job_id, tag)"
                      + " SELECT job_id, ? FROM scheduler_job_tag WHERE tag = ?")) {
        insert.setString(1, "\u3000");
        insert.setString(2, "\u3000gpu\u3000");
        assertEquals(1, insert.executeUpdate());
      }
      expected.add("\u3000");
      assertTrue(
          assertThrows(SchemaMigrationException.class, migrator::migrate)
              .getMessage()
              .contains("rename it to a distinct nonblank tag"));
      assertEquals(expected, liveTagSpellings());
      assertTrue(schemaVersionRows().stream().noneMatch(row -> row.version().equals(version)));

      try (var connection = newJdbcConnection();
          var replace =
              connection.prepareStatement(
                  "UPDATE scheduler_job_tag SET tag = 'reviewed' WHERE tag = ?")) {
        replace.setString(1, "\u3000");
        assertEquals(1, replace.executeUpdate());
      }
      expected.remove("\u3000");
      expected.remove("\u3000gpu\u3000");
      expected.addAll(Set.of("gpu", "reviewed"));
      assertEquals(1, migrator.migrate().appliedCount());
      assertEquals(expected, liveTagSpellings());
      assertEquals(0, migrator.migrate().appliedCount());
    } finally {
      if (previous == null) System.clearProperty(routingProperty);
      else System.setProperty(routingProperty, previous);
    }
  }

  private Set<String> liveTagSpellings() throws SQLException {
    try (var connection = newJdbcConnection();
        var statement = connection.createStatement();
        var rows = statement.executeQuery("SELECT tag FROM scheduler_job_tag")) {
      var tags = new HashSet<String>();
      while (rows.next()) tags.add(rows.getString(1));
      return tags;
    }
  }

  @Test
  void standaloneTagMigrationExplainsJavaHandoff() throws Exception {
    var script =
        newMigrator().discoverMigrations().stream()
            .filter(m -> m.description().equals("normalize job tags"))
            .findFirst()
            .orElseThrow();
    try (var connection = newJdbcConnection();
        var statement = connection.createStatement()) {
      var failure = assertThrows(SQLException.class, () -> statement.execute(script.sql()));
      assertTrue(
          failure.getMessage().contains("JobTagMigration.migrate(connection)"),
          failure::getMessage);
    }
  }

  @Test
  void cancelClaimMigrationIsListedAndIdempotent() throws Exception {
    resetDatabase();
    var migrator = newMigrator();
    var migration =
        migrator.discoverMigrations().stream()
            .filter(script -> script.description().equals("canceled claim seq"))
            .findFirst()
            .orElseThrow();
    migrator.migrate();
    try (Connection connection = newJdbcConnection();
        var statement = connection.createStatement()) {
      try (var rows =
          statement.executeQuery("SELECT canceled_claim_seq FROM scheduler_job WHERE 1 = 0")) {
        assertEquals(1, rows.getMetaData().getColumnCount());
      }
      statement.executeUpdate(
          "DELETE FROM ratchet_schema_version WHERE version = '" + migration.version() + "'");
    }
    assertEquals(
        List.of(migration.version()),
        migrator.migrate().applied().stream()
            .map(SchemaMigrator.MigrationScript::version)
            .toList());
    assertEquals(0, migrator.migrate().appliedCount());
  }

  @Test
  void claimExecutionAuditMigrationAddsNullableColumnsAndCanBeRetried() throws Exception {
    resetDatabase();
    var migrator = newMigrator();
    String version = appliedVersion(migrator.migrate(), "claim_execution_audit");

    try (Connection connection = newJdbcConnection();
        var statement = connection.createStatement();
        var markPending =
            connection.prepareStatement("DELETE FROM ratchet_schema_version WHERE version = ?")) {
      try (var rows =
          statement.executeQuery(
              "SELECT claim_seq, cancel_accepted_at FROM scheduler_job_execution WHERE 1 = 0")) {
        var columns = rows.getMetaData();
        assertEquals(2, columns.getColumnCount());
        assertEquals(ResultSetMetaData.columnNullable, columns.isNullable(1));
        assertEquals(ResultSetMetaData.columnNullable, columns.isNullable(2));
      }
      markPending.setString(1, version);
      assertEquals(1, markPending.executeUpdate());
    }

    assertEquals(
        List.of(version),
        migrator.migrate().applied().stream()
            .map(SchemaMigrator.MigrationScript::version)
            .toList());
    assertEquals(0, migrator.migrate().appliedCount());
  }

  @Test
  void migratesVirginSchemaThenIsIdempotentOnRerun() throws Exception {
    resetDatabase();

    SchemaMigrator.MigrationResult first = newMigrator().migrate();
    assertTrue(first.appliedCount() > 0, "expected at least one migration applied");
    assertEquals(0, first.skippedCount());
    assertTrue(tableExists("scheduler_job_queue"), "core table should exist after migration");

    assertSchemaVersionRowsMatch(first.applied());

    SchemaMigrator.MigrationResult second = newMigrator().migrate();
    assertEquals(0, second.appliedCount());
    assertEquals(first.appliedCount(), second.skippedCount());
    assertSchemaVersionRowsMatch(second.skipped());
  }

  @Test
  void refusesANewerSchemaBeforeRunningAPendingMigration() throws Exception {
    resetDatabase();
    var migrator = newMigrator();
    migrator.migrate();
    String supported = lastVersion(migrator);
    try (Connection connection = newJdbcConnection();
        var statement = connection.createStatement()) {
      // Put back the column that V009 drops, so that running V009 again would be visible.
      statement.executeUpdate("ALTER TABLE scheduler_node ADD node_info VARCHAR(10)");
      statement.executeUpdate("DELETE FROM ratchet_schema_version WHERE version = '009'");
    }
    recordUnbundledVersion("999");

    for (Executable startup : List.<Executable>of(migrator::migrate, migrator::validate)) {
      var failure = assertThrows(SchemaMigrationException.class, startup);
      assertTrue(
          failure.getMessage().contains("newer than this runtime supports"), failure::getMessage);
      assertTrue(failure.getMessage().contains("migration 999"), failure::getMessage);
      assertTrue(
          failure.getMessage().contains("migrations up to " + supported), failure::getMessage);
    }
    assertTrue(nodeInfoColumnExists(), "V009 must not run against a newer schema");
    assertTrue(schemaVersionRows().stream().noneMatch(row -> row.version().equals("009")));

    // The pending script still runs once the ledger matches this version again.
    forgetVersion("999");
    assertEquals(List.of("009"), versions(migrator.migrate().applied()));
    assertFalse(nodeInfoColumnExists(), "V009 should run once the schema is no longer newer");
  }

  @Test
  void refusesAnUnbundledMigrationBelowTheHighestBundledOne() throws Exception {
    resetDatabase();
    var migrator = newMigrator();
    migrator.migrate();
    recordUnbundledVersion("000");

    for (Executable startup : List.<Executable>of(migrator::migrate, migrator::validate)) {
      var failure = assertThrows(SchemaMigrationException.class, startup);
      assertTrue(failure.getMessage().contains("does not bundle [000]"), failure::getMessage);
    }
  }

  @Test
  void upgradesASchemaThatIsMissingOnlyTheLatestMigration() throws Exception {
    resetDatabase();
    var migrator = newMigrator();
    migrator.migrate();
    String latest = lastVersion(migrator);
    forgetVersion(latest);

    var upgrade = migrator.migrate();

    assertEquals(List.of(latest), versions(upgrade.applied()));
    assertSchemaVersionRowsMatch(migrator.discoverMigrations());
  }

  private static String lastVersion(SchemaMigrator migrator) throws IOException {
    var scripts = migrator.discoverMigrations();
    return scripts.get(scripts.size() - 1).version();
  }

  private static List<String> versions(List<SchemaMigrator.MigrationScript> scripts) {
    return scripts.stream().map(SchemaMigrator.MigrationScript::version).toList();
  }

  private void recordUnbundledVersion(String version) throws SQLException {
    try (Connection connection = newJdbcConnection();
        var insert =
            connection.prepareStatement(
                "INSERT INTO ratchet_schema_version (version, description, checksum)"
                    + " VALUES (?, 'not bundled', 'not-bundled')")) {
      insert.setString(1, version);
      insert.executeUpdate();
    }
  }

  private void forgetVersion(String version) throws SQLException {
    try (Connection connection = newJdbcConnection();
        var delete =
            connection.prepareStatement("DELETE FROM ratchet_schema_version WHERE version = ?")) {
      delete.setString(1, version);
      assertEquals(1, delete.executeUpdate());
    }
  }

  @Test
  void archiveTagsMigrationKeepsStoredTagsAndAcceptsMore(@TempDir Path resources) throws Exception {
    resetDatabase();
    String version = migrateUpToArchiveTags(resources);
    String longest = "界".repeat(511) + "é";
    insertArchivedTags(1, null);
    insertArchivedTags(2, "billing,Café");
    insertArchivedTags(3, longest);
    assertThrows(SQLException.class, () -> insertArchivedTags(4, longest + ",x"));

    var migrator = newMigrator();
    assertEquals(version, versions(migrator.migrate().applied()).get(0));

    insertArchivedTags(4, longest + ",x".repeat(100_000));
    var expected = new ArrayList<>(Arrays.asList(null, "billing,Café", longest));
    expected.add(longest + ",x".repeat(100_000));
    assertEquals(expected, archivedTags());

    forgetVersion(version);
    assertEquals(List.of(version), versions(migrator.migrate().applied()));
    assertEquals(expected, archivedTags());
    assertEquals(0, migrator.migrate().appliedCount());
  }

  /**
   * Runs the migrations that come before the wider tags column of the archive.
   *
   * @return the version that makes the column wider
   */
  protected final String migrateUpToArchiveTags(Path resources) throws Exception {
    String prefix = "before-archive-tags";
    Path directory = Files.createDirectory(resources.resolve(prefix));
    String version = null;
    for (var script : newMigrator().discoverMigrations()) {
      if (script.resourceName().endsWith("__widen_archive_tags.sql")) {
        version = script.version();
        break;
      }
      Files.writeString(
          directory.resolve(Path.of(script.resourceName()).getFileName()), script.sql());
    }
    assertNotNull(version, "no migration makes the archived tags wider");
    Thread thread = Thread.currentThread();
    ClassLoader original = thread.getContextClassLoader();
    try (var loader = new URLClassLoader(new URL[] {resources.toUri().toURL()}, original)) {
      thread.setContextClassLoader(loader);
      new SchemaMigrator(dataSource(), dialect(), prefix).migrate();
    } finally {
      thread.setContextClassLoader(original);
    }
    return version;
  }

  /** Adds one archive row. {@link #archivedTags()} returns the rows in the order of their ids. */
  protected final void insertArchivedTags(int id, String tags) throws SQLException {
    Object key = storedId(new UUID(0, id));
    try (var connection = newJdbcConnection();
        var insert =
            connection.prepareStatement(
                """
                INSERT INTO scheduler_job_archive (archive_id, original_job_id, final_status,
                  job_type, priority, max_retries, backoff_policy, original_scheduled_time,
                  original_created_at, archived_at, tags)
                VALUES (?, ?, 'SUCCEEDED', 'SINGLE', 2, 0, 'NONE', CURRENT_TIMESTAMP,
                  CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, ?)
                """)) {
      insert.setObject(1, key);
      insert.setObject(2, key);
      insert.setString(3, tags);
      insert.executeUpdate();
    }
  }

  protected final List<String> archivedTags() throws SQLException {
    try (var connection = newJdbcConnection();
        var statement = connection.createStatement();
        var rows =
            statement.executeQuery("SELECT tags FROM scheduler_job_archive ORDER BY archive_id")) {
      var tags = new ArrayList<String>();
      while (rows.next()) tags.add(rows.getString(1));
      return tags;
    }
  }

  @Test
  void priorityClaimMigrationPreservesBothIndexesOnRepeat() throws Exception {
    resetDatabase();
    newMigrator().migrate();
    try (Connection connection = newJdbcConnection();
        var statement = connection.createStatement()) {
      // Simulate applying the migration to a consolidated schema whose index already exists.
      statement.executeUpdate("DELETE FROM ratchet_schema_version WHERE version = '008'");
    }
    var result = newMigrator().migrate();
    assertEquals(
        List.of("008"),
        result.applied().stream().map(SchemaMigrator.MigrationScript::version).toList());
    try (Connection connection = newJdbcConnection()) {
      var metadata = connection.getMetaData();
      String table =
          metadata.storesUpperCaseIdentifiers() ? "SCHEDULER_JOB_QUEUE" : "scheduler_job_queue";
      var names = new HashSet<String>();
      try (ResultSet rows =
          metadata.getIndexInfo(
              connection.getCatalog(), connection.getSchema(), table, false, false)) {
        while (rows.next()) {
          String name = rows.getString("INDEX_NAME");
          if (name != null) {
            names.add(name.toLowerCase(Locale.ROOT));
          }
        }
      }
      assertTrue(names.contains("idx_claim_executable"), names.toString());
      assertTrue(names.contains("idx_claim_pending_priority"), names.toString());
    }
  }

  @Test
  void nodeInfoDropMigrationIsIdempotentOnRepeat() throws Exception {
    resetDatabase();
    newMigrator().migrate();
    assertFalse(nodeInfoColumnExists(), "V009 should drop scheduler_node.node_info");
    try (Connection connection = newJdbcConnection();
        var statement = connection.createStatement()) {
      // Simulate applying the migration to a consolidated schema that never had the column.
      statement.executeUpdate("DELETE FROM ratchet_schema_version WHERE version = '009'");
    }
    var result = newMigrator().migrate();
    assertEquals(
        List.of("009"),
        result.applied().stream().map(SchemaMigrator.MigrationScript::version).toList());
    assertFalse(nodeInfoColumnExists(), "scheduler_node.node_info should stay absent");
  }

  @Test
  void claimSequenceMigrationIsIdempotentOnRepeat() throws Exception {
    resetDatabase();
    String version = appliedVersion(newMigrator().migrate(), "claim_seq");
    try (Connection connection = newJdbcConnection()) {
      var metadata = connection.getMetaData();
      boolean upper = metadata.storesUpperCaseIdentifiers();
      for (String table : List.of("scheduler_job", "scheduler_job_queue")) {
        try (ResultSet columns =
            metadata.getColumns(
                connection.getCatalog(),
                connection.getSchema(),
                upper ? table.toUpperCase(Locale.ROOT) : table,
                upper ? "CLAIM_SEQ" : "claim_seq")) {
          assertTrue(columns.next(), table + ".claim_seq must exist after migration");
          assertEquals(0, columns.getInt("NULLABLE"), "claim_seq must be NOT NULL");
        }
      }
      try (var statement =
          connection.prepareStatement("DELETE FROM ratchet_schema_version WHERE version = ?")) {
        statement.setString(1, version);
        statement.executeUpdate();
      }
    }
    var repeated = newMigrator().migrate();
    assertEquals(
        List.of(version),
        repeated.applied().stream().map(SchemaMigrator.MigrationScript::version).toList());
  }

  @Test
  void crashCountMigrationIsIdempotentOnRepeat() throws Exception {
    resetDatabase();
    String version = appliedVersion(newMigrator().migrate(), "crash_count");
    try (Connection connection = newJdbcConnection()) {
      var metadata = connection.getMetaData();
      boolean upper = metadata.storesUpperCaseIdentifiers();
      try (ResultSet columns =
          metadata.getColumns(
              connection.getCatalog(),
              connection.getSchema(),
              upper ? "SCHEDULER_JOB_QUEUE" : "scheduler_job_queue",
              upper ? "CRASH_COUNT" : "crash_count")) {
        assertTrue(columns.next(), "crash_count must exist after migration");
        assertEquals(0, columns.getInt("NULLABLE"), "crash_count must be NOT NULL");
      }
      try (var statement =
          connection.prepareStatement("DELETE FROM ratchet_schema_version WHERE version = ?")) {
        statement.setString(1, version);
        statement.executeUpdate();
      }
    }
    var repeated = newMigrator().migrate();
    assertEquals(
        List.of(version),
        repeated.applied().stream().map(SchemaMigrator.MigrationScript::version).toList());
  }

  @Test
  void targetMissingSinceMigrationIsIdempotentOnRepeat() throws Exception {
    resetDatabase();
    String version = appliedVersion(newMigrator().migrate(), "target_missing_since");
    try (Connection connection = newJdbcConnection()) {
      var metadata = connection.getMetaData();
      boolean upper = metadata.storesUpperCaseIdentifiers();
      try (ResultSet columns =
          metadata.getColumns(
              connection.getCatalog(),
              connection.getSchema(),
              upper ? "SCHEDULER_JOB_QUEUE" : "scheduler_job_queue",
              upper ? "TARGET_MISSING_SINCE" : "target_missing_since")) {
        assertTrue(columns.next(), "target_missing_since must exist after migration");
        assertEquals(1, columns.getInt("NULLABLE"), "target_missing_since must be nullable");
      }
      try (var statement =
          connection.prepareStatement("DELETE FROM ratchet_schema_version WHERE version = ?")) {
        statement.setString(1, version);
        statement.executeUpdate();
      }
    }
    var repeated = newMigrator().migrate();
    assertEquals(
        List.of(version),
        repeated.applied().stream().map(SchemaMigrator.MigrationScript::version).toList());
  }

  @Test
  void recurringOverlapPolicyMigrationFinishesAfterAnInterruption() throws Exception {
    resetDatabase();
    String version = appliedVersion(newMigrator().migrate(), "recurring_overlap_policy");
    assertOverlapPolicySchema();
    try (Connection connection = newJdbcConnection();
        var statement =
            connection.prepareStatement("DELETE FROM ratchet_schema_version WHERE version = ?")) {
      statement.setString(1, version);
      statement.executeUpdate();
      // MySQL and Oracle commit each DDL statement, so the script can stop before the last one.
      try (Statement ddl = connection.createStatement()) {
        ddl.execute(
            "CREATE INDEX idx_job_recurring_master_id ON scheduler_job (recurring_master_id)");
      }
    }
    var repeated = newMigrator().migrate();
    assertEquals(
        List.of(version),
        repeated.applied().stream().map(SchemaMigrator.MigrationScript::version).toList());
    assertOverlapPolicySchema();
  }

  private void assertOverlapPolicySchema() throws SQLException {
    try (Connection connection = newJdbcConnection()) {
      var metadata = connection.getMetaData();
      boolean upper = metadata.storesUpperCaseIdentifiers();
      try (ResultSet columns =
          metadata.getColumns(
              connection.getCatalog(),
              connection.getSchema(),
              upper ? "SCHEDULER_RECURRING_JOB" : "scheduler_recurring_job",
              upper ? "OVERLAP_POLICY" : "overlap_policy")) {
        assertTrue(columns.next(), "overlap_policy must exist after migration");
        assertEquals(0, columns.getInt("NULLABLE"), "overlap_policy must be NOT NULL");
        assertTrue(
            columns.getString("COLUMN_DEF").contains("ALLOW"),
            "existing schedules and inserts of older nodes must keep overlapping runs");
      }
      Map<String, List<String>> indexes = new HashMap<>();
      try (ResultSet rows =
          metadata.getIndexInfo(
              connection.getCatalog(),
              connection.getSchema(),
              upper ? "SCHEDULER_JOB" : "scheduler_job",
              false,
              true)) {
        while (rows.next()) {
          if (rows.getString("INDEX_NAME") != null) {
            indexes
                .computeIfAbsent(
                    rows.getString("INDEX_NAME").toLowerCase(Locale.ROOT), key -> new ArrayList<>())
                .add(rows.getString("COLUMN_NAME").toLowerCase(Locale.ROOT));
          }
        }
      }
      assertEquals(
          List.of("recurring_master_id", "terminal_status"),
          indexes.get("idx_job_recurring_terminal"));
      assertFalse(indexes.containsKey("idx_job_recurring_master_id"));
    }
  }

  @Test
  void jobRowVersionMigrationIsIdempotentOnRepeat() throws Exception {
    resetDatabase();
    String version = appliedVersion(newMigrator().migrate(), "job_row_version");
    try (Connection connection = newJdbcConnection()) {
      var metadata = connection.getMetaData();
      boolean upper = metadata.storesUpperCaseIdentifiers();
      try (ResultSet columns =
          metadata.getColumns(
              connection.getCatalog(),
              connection.getSchema(),
              upper ? "SCHEDULER_JOB" : "scheduler_job",
              upper ? "ROW_VERSION" : "row_version")) {
        assertTrue(columns.next(), "row_version must exist after migration");
        assertEquals(0, columns.getInt("NULLABLE"), "row_version must be NOT NULL");
      }
      try (var statement =
          connection.prepareStatement("DELETE FROM ratchet_schema_version WHERE version = ?")) {
        statement.setString(1, version);
        statement.executeUpdate();
      }
    }
    var repeated = newMigrator().migrate();
    assertEquals(
        List.of(version),
        repeated.applied().stream().map(SchemaMigrator.MigrationScript::version).toList());
  }

  @Test
  void batchReducerMigrationIsIdempotentOnRepeat() throws Exception {
    resetDatabase();
    String version = appliedVersion(newMigrator().migrate(), "batch_reducer");
    try (Connection connection = newJdbcConnection()) {
      var metadata = connection.getMetaData();
      boolean upper = metadata.storesUpperCaseIdentifiers();
      for (String column : List.of("reducer", "fold_claimed_at")) {
        try (ResultSet columns =
            metadata.getColumns(
                connection.getCatalog(),
                connection.getSchema(),
                upper ? "SCHEDULER_BATCH" : "scheduler_batch",
                upper ? column.toUpperCase(Locale.ROOT) : column)) {
          assertTrue(columns.next(), "scheduler_batch." + column + " must exist");
        }
      }
      try (var statement =
          connection.prepareStatement("DELETE FROM ratchet_schema_version WHERE version = ?")) {
        statement.setString(1, version);
        statement.executeUpdate();
      }
    }
    var repeated = newMigrator().migrate();
    assertEquals(
        List.of(version),
        repeated.applied().stream().map(SchemaMigrator.MigrationScript::version).toList());
  }

  @Test
  void resourceWaiterMigrationIsIdempotentOnRepeat() throws Exception {
    resetDatabase();
    String version = appliedVersion(newMigrator().migrate(), "resource_waiter");
    try (Connection connection = newJdbcConnection()) {
      var metadata = connection.getMetaData();
      boolean upper = metadata.storesUpperCaseIdentifiers();
      try (ResultSet tables =
          metadata.getTables(
              connection.getCatalog(),
              connection.getSchema(),
              upper ? "SCHEDULER_RESOURCE_WAITER" : "scheduler_resource_waiter",
              new String[] {"TABLE"})) {
        assertTrue(tables.next(), "scheduler_resource_waiter must exist");
      }
      try (var statement =
          connection.prepareStatement("DELETE FROM ratchet_schema_version WHERE version = ?")) {
        statement.setString(1, version);
        statement.executeUpdate();
      }
    }
    var repeated = newMigrator().migrate();
    assertEquals(
        List.of(version),
        repeated.applied().stream().map(SchemaMigrator.MigrationScript::version).toList());
  }

  @Test
  void businessKeyHoldMigrationIsIdempotentOnRepeat() throws Exception {
    resetDatabase();
    String version = appliedVersion(newMigrator().migrate(), "business_key_hold");
    try (Connection connection = newJdbcConnection()) {
      var metadata = connection.getMetaData();
      boolean upper = metadata.storesUpperCaseIdentifiers();
      try (ResultSet columns =
          metadata.getColumns(
              connection.getCatalog(),
              connection.getSchema(),
              upper ? "SCHEDULER_BUSINESS_KEY_RESERVATION" : "scheduler_business_key_reservation",
              upper ? "HELD_UNTIL" : "held_until")) {
        assertTrue(columns.next(), "scheduler_business_key_reservation.held_until must exist");
      }
      try (var statement =
          connection.prepareStatement("DELETE FROM ratchet_schema_version WHERE version = ?")) {
        statement.setString(1, version);
        statement.executeUpdate();
      }
    }
    var repeated = newMigrator().migrate();
    assertEquals(
        List.of(version),
        repeated.applied().stream().map(SchemaMigrator.MigrationScript::version).toList());
  }

  @Test
  void partitionSetsMigrationIsIdempotentOnRepeat() throws Exception {
    resetDatabase();
    String version = appliedVersion(newMigrator().migrate(), "partition_sets");
    try (Connection connection = newJdbcConnection()) {
      var metadata = connection.getMetaData();
      boolean upper = metadata.storesUpperCaseIdentifiers();
      for (String column : List.of("partition_set_id", "generation")) {
        try (ResultSet columns =
            metadata.getColumns(
                connection.getCatalog(),
                connection.getSchema(),
                upper ? "SCHEDULER_BATCH" : "scheduler_batch",
                upper ? column.toUpperCase(Locale.ROOT) : column)) {
          assertTrue(columns.next(), "scheduler_batch." + column + " must exist");
        }
      }
      try (var statement =
          connection.prepareStatement("DELETE FROM ratchet_schema_version WHERE version = ?")) {
        statement.setString(1, version);
        statement.executeUpdate();
      }
    }
    var repeated = newMigrator().migrate();
    assertEquals(
        List.of(version),
        repeated.applied().stream().map(SchemaMigrator.MigrationScript::version).toList());
  }

  @Test
  void batchChildRunTimeMigrationCanRunAgain() throws Exception {
    resetDatabase();
    var migrator = newMigrator();
    String version = appliedVersion(migrator.migrate(), "batch_child_run_time");
    try (var connection = newJdbcConnection();
        var statement = connection.createStatement();
        var pending =
            connection.prepareStatement("DELETE FROM ratchet_schema_version WHERE version = ?")) {
      // A running older node inserts batches and advances counters without naming the new column.
      Object id = storedId(UUID.randomUUID());
      try (var parent =
              connection.prepareStatement(
                  """
           INSERT INTO scheduler_job (job_id, job_type, payload, idempotency_key, created_at)
           VALUES (?, 'BATCH_PARENT', '{}', 'batch-time', CURRENT_TIMESTAMP)
           """);
          var batch =
              connection.prepareStatement(
                  "INSERT INTO scheduler_batch (batch_id, total_items) VALUES (?, 1)")) {
        parent.setObject(1, id);
        parent.executeUpdate();
        batch.setObject(1, id);
        batch.executeUpdate();
      }
      assertEquals(
          1,
          statement.executeUpdate(
              "UPDATE scheduler_batch SET completed_items = completed_items + 1"));
      try (var rows = statement.executeQuery("SELECT child_run_time_ms FROM scheduler_batch")) {
        assertTrue(rows.next());
        assertEquals(0L, rows.getLong(1));
        assertFalse(rows.wasNull());
      }
      pending.setString(1, version);
      assertEquals(1, pending.executeUpdate());
    }
    assertEquals(1, migrator.migrate().appliedCount());
    assertEquals(0, migrator.migrate().appliedCount());
  }

  @Test
  void logMigrationAcceptsOlderWritersAndCanRunAgain() throws Exception {
    resetDatabase();
    var migrator = newMigrator();
    String version = appliedVersion(migrator.migrate(), "job_log_encryption");
    String level = dialect().id().equals("oracle") ? "\"level\"" : "level";
    try (var connection = newJdbcConnection();
        var parent =
            connection.prepareStatement(
                """
         INSERT INTO scheduler_job (job_id, job_type, payload, idempotency_key, created_at)
         VALUES (?, 'BATCH_PARENT', '{}', 'log-parent', CURRENT_TIMESTAMP)
         """);
        var log =
            connection.prepareStatement(
                """
         INSERT INTO scheduler_job_log (log_id, job_id, ts, %s, message)
         VALUES (?, ?, CURRENT_TIMESTAMP, 'INFO', 'plain')
         """
                    .formatted(level));
        var pending =
            connection.prepareStatement("DELETE FROM ratchet_schema_version WHERE version = ?")) {
      Object id = storedId(UUID.randomUUID());
      parent.setObject(1, id);
      parent.executeUpdate();
      log.setObject(1, storedId(UUID.randomUUID()));
      log.setObject(2, id);
      log.executeUpdate();
      pending.setString(1, version);
      assertEquals(1, pending.executeUpdate());
    }
    assertEquals(1, migrator.migrate().appliedCount());
    try (var connection = newJdbcConnection();
        var statement = connection.createStatement();
        var rows =
            statement.executeQuery(
                """
          SELECT message, encrypted_message, message_key_id, encrypted_mdc, mdc_key_id
          FROM scheduler_job_log
          """)) {
      assertTrue(rows.next());
      assertEquals("plain", rows.getString(1));
      assertFalse(rows.getBoolean(2));
      assertFalse(rows.wasNull());
      assertNull(rows.getString(3));
      assertFalse(rows.getBoolean(4));
      assertFalse(rows.wasNull());
      assertNull(rows.getString(5));
    }
  }

  /** Stores number their migrations independently, so tests find a script by its name. */
  private static String appliedVersion(SchemaMigrator.MigrationResult result, String name) {
    return result.applied().stream()
        .filter(script -> script.resourceName().endsWith("__" + name + ".sql"))
        .map(SchemaMigrator.MigrationScript::version)
        .findFirst()
        .orElseThrow(() -> new AssertionError("no applied migration named " + name));
  }

  private boolean nodeInfoColumnExists() throws SQLException {
    try (Connection connection = newJdbcConnection()) {
      var metadata = connection.getMetaData();
      boolean upper = metadata.storesUpperCaseIdentifiers();
      try (ResultSet rows =
          metadata.getColumns(
              connection.getCatalog(),
              connection.getSchema(),
              upper ? "SCHEDULER_NODE" : "scheduler_node",
              upper ? "NODE_INFO" : "node_info")) {
        return rows.next();
      }
    }
  }

  @Test
  @SuppressWarnings("AutoCloseableResource")
  void parallelMigratorsConvergeUnderAdvisoryLock() throws Exception {
    resetDatabase();

    CountDownLatch ready = new CountDownLatch(2);
    CountDownLatch go = new CountDownLatch(1);
    Callable<SchemaMigrator.MigrationResult> task =
        () -> {
          ready.countDown();
          go.await();
          return newMigrator().migrate();
        };
    // Java 17 ExecutorService is not AutoCloseable; the finally block below already shuts the
    // pool down and awaits termination.
    ExecutorService pool = Executors.newFixedThreadPool(2);
    List<Future<SchemaMigrator.MigrationResult>> futures = new ArrayList<>();
    int totalApplied = 0;
    int totalSkipped = 0;
    try {
      futures.add(pool.submit(task));
      futures.add(pool.submit(task));
      assertTrue(ready.await(15, TimeUnit.SECONDS));
      go.countDown();

      for (Future<SchemaMigrator.MigrationResult> future : futures) {
        SchemaMigrator.MigrationResult result = future.get(120, TimeUnit.SECONDS);
        totalApplied += result.appliedCount();
        totalSkipped += result.skippedCount();
      }
    } finally {
      for (Future<SchemaMigrator.MigrationResult> future : futures) {
        if (!future.isDone()) {
          future.cancel(true);
        }
      }
      pool.shutdown();
      if (!pool.awaitTermination(15, TimeUnit.SECONDS)) {
        pool.shutdownNow();
        assertTrue(
            pool.awaitTermination(15, TimeUnit.SECONDS), "Executor should terminate cleanly");
      }
    }

    List<SchemaMigrator.MigrationScript> expected = newMigrator().discoverMigrations();
    assertSchemaVersionRowsMatch(expected);
    assertEquals(expected.size(), totalApplied, "applied total must equal final version-row count");
    assertEquals(expected.size(), totalSkipped, "skipped total must equal final version-row count");
  }

  protected final SchemaMigrator newMigrator() {
    return new SchemaMigrator(dataSource(), dialect());
  }

  protected boolean tableExists(String name) throws SQLException {
    try (Connection c = newJdbcConnection();
        ResultSet rs = c.getMetaData().getTables(null, null, name, new String[] {"TABLE"})) {
      return rs.next();
    }
  }

  protected final void assertSchemaVersionRowsMatch(
      List<SchemaMigrator.MigrationScript> expectedScripts) throws SQLException {
    List<SchemaVersionRow> actual = schemaVersionRows();
    List<SchemaVersionRow> expected =
        expectedScripts.stream()
            .map(
                script ->
                    new SchemaVersionRow(script.version(), script.description(), script.checksum()))
            .sorted(Comparator.comparingInt(SchemaVersionRow::numericVersion))
            .toList();

    assertEquals(expected, actual, "schema version ledger should match migration scripts exactly");
    assertEquals(
        actual.size(),
        actual.stream().map(SchemaVersionRow::version).distinct().count(),
        "schema version ledger should not contain duplicate versions");
    assertTrue(
        actual.stream().allMatch(row -> row.checksum() != null && !row.checksum().isBlank()),
        "schema version ledger should record every migration checksum");
    for (int i = 0; i < actual.size(); i++) {
      assertEquals(i + 1, actual.get(i).numericVersion(), "schema version ledger has a gap");
    }
  }

  private List<SchemaVersionRow> schemaVersionRows() throws SQLException {
    try (Connection c = newJdbcConnection();
        PreparedStatement s =
            c.prepareStatement(
                "SELECT version, description, checksum FROM ratchet_schema_version ORDER BY"
                    + " version");
        ResultSet rs = s.executeQuery()) {
      List<SchemaVersionRow> rows = new ArrayList<>();
      while (rs.next()) {
        rows.add(new SchemaVersionRow(rs.getString(1), rs.getString(2), rs.getString(3)));
      }
      return rows;
    }
  }

  private record SchemaVersionRow(String version, String description, String checksum) {

    private int numericVersion() {
      return Integer.parseInt(version);
    }
  }
}
