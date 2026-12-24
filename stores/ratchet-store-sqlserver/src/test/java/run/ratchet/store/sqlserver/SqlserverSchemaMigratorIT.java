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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.mssqlserver.MSSQLServerContainer;
import run.ratchet.store.entity.ResourcePermitEntity;
import run.ratchet.store.migration.SchemaMigrationDialect;
import run.ratchet.store.migration.SchemaMigrator;
import run.ratchet.store.sql.SqlDialectCodec;
import run.ratchet.store.sqlserver.converter.UuidByteArrayConverter;
import run.ratchet.tck.store.AbstractSchemaMigratorContract;
import run.ratchet.tck.store.JdbcDriverDataSource;

/**
 * Runs {@link SchemaMigrator} against a virgin SQL Server Testcontainer (no init script). Verifies
 * that the migrator brings the schema up from empty, is idempotent on re-run, and converges under
 * {@code sp_getapplock} when two threads race.
 */
class SqlserverSchemaMigratorIT extends AbstractSchemaMigratorContract {

  @SuppressWarnings({"resource", "rawtypes"})
  private static final MSSQLServerContainer CONTAINER = MssqlContainers.create();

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
                WHERE table_schema = SCHEMA_NAME()
                  AND ((column_name = 'caller_principal'
                           AND table_name IN ('scheduler_job', 'scheduler_recurring_job', 'scheduler_recurring_job_archive'))
                    OR (table_name = 'scheduler_job_properties' AND column_name IN ('property_key', 'value'))
                    OR (table_name = 'scheduler_job_extension_state' AND column_name = 'namespace'))
                """)) {
      int count = 0;
      while (rows.next()) {
        String collation = rows.getString(1);
        assertTrue(collation.endsWith("_BIN2") || collation.endsWith("_BIN2_UTF8"), collation);
        count++;
      }
      assertEquals(6, count);
    }
  }

  @Test
  void exactComparisonMigrationOnlyRebuildsDependentStatistics() throws Exception {
    resetDatabase();
    var migrator = newMigrator();
    migrator.migrate();
    try (var connection = newJdbcConnection();
        var statement = connection.createStatement()) {
      statement.executeUpdate("DELETE FROM ratchet_schema_version WHERE version = '022'");
      statement.executeUpdate(
          "ALTER TABLE scheduler_job ALTER COLUMN caller_principal NVARCHAR(255) COLLATE"
              + " Latin1_General_100_CI_AI NULL");
      statement.executeUpdate(
          """
          INSERT INTO scheduler_job (job_id, job_type, payload, idempotency_key, business_key, caller_principal)
          VALUES (0x01, 'SINGLE', '{}', 'fixture', 'catalog', 'Blue')
          """);
      statement.executeUpdate(
          "CREATE STATISTICS fixture_direct ON scheduler_job (caller_principal) WITH FULLSCAN,"
              + " NORECOMPUTE");
      statement.executeUpdate(
          "CREATE STATISTICS fixture_predicate ON scheduler_job (priority) WHERE caller_principal"
              + " IS NOT NULL WITH FULLSCAN, NORECOMPUTE");
      statement.executeUpdate(
          "CREATE STATISTICS fixture_other ON scheduler_job (priority) WITH FULLSCAN, NORECOMPUTE");
      statement.executeUpdate(
          "CREATE STATISTICS fixture_other_filter ON scheduler_job (priority) WHERE business_key IS"
              + " NOT NULL WITH FULLSCAN, NORECOMPUTE");
      var before = fixtureStatisticTimes(statement, "scheduler_job");
      assertEquals(
          List.of("022"),
          migrator.migrate().applied().stream()
              .map(SchemaMigrator.MigrationScript::version)
              .toList());
      var after = fixtureStatisticTimes(statement, "scheduler_job");
      assertEquals(before.keySet(), after.keySet());
      assertNotEquals(before.get("fixture_direct"), after.get("fixture_direct"));
      assertNotEquals(before.get("fixture_predicate"), after.get("fixture_predicate"));
      assertEquals(before.get("fixture_other"), after.get("fixture_other"));
      assertEquals(before.get("fixture_other_filter"), after.get("fixture_other_filter"));
    }
  }

  @Test
  void wideningPropertiesPreservesStoredDataAndDependentStatistics(@TempDir Path resources)
      throws Exception {
    migrateThrough23(resources);
    var migrator = newMigrator();
    try (var c = newJdbcConnection();
        var st = c.createStatement()) {
      st.executeUpdate(
          "INSERT INTO scheduler_job (job_id,job_type,payload,idempotency_key,business_key) VALUES (0x01,'SINGLE','{}','fixture','catalog')");
      st.executeUpdate(
          "INSERT INTO scheduler_job_properties(job_id,property_key,value) SELECT job_id,'ext.value',N'Café ' FROM scheduler_job");
      st.executeUpdate(
          "CREATE STATISTICS fixture_direct ON scheduler_job_properties (value) WITH FULLSCAN, NORECOMPUTE");
      st.executeUpdate(
          "CREATE STATISTICS fixture_predicate ON scheduler_job_properties (property_key) WHERE value IS NOT NULL WITH FULLSCAN, NORECOMPUTE");
      st.executeUpdate(
          "CREATE STATISTICS fixture_other ON scheduler_job_properties (property_key) WITH FULLSCAN, NORECOMPUTE");
      st.executeUpdate(
          "CREATE STATISTICS fixture_other_filter ON scheduler_job_properties (property_key) WHERE property_key IS NOT NULL WITH FULLSCAN, NORECOMPUTE");
      var before = fixtureStatisticTimes(st, "scheduler_job_properties");
      assertEquals(
          List.of("024", "025", "026", "027", "028", "029", "030", "031", "032"),
          migrator.migrate().applied().stream()
              .map(SchemaMigrator.MigrationScript::version)
              .toList());
      var after = fixtureStatisticTimes(st, "scheduler_job_properties");
      assertNotEquals(before.get("fixture_direct"), after.get("fixture_direct"));
      assertNotEquals(before.get("fixture_predicate"), after.get("fixture_predicate"));
      assertEquals(before.get("fixture_other"), after.get("fixture_other"));
      assertEquals(before.get("fixture_other_filter"), after.get("fixture_other_filter"));
      assertTrue(migrator.migrate().applied().isEmpty());
      try (var rows =
          st.executeQuery("SELECT value, DATALENGTH(value) FROM scheduler_job_properties")) {
        assertTrue(rows.next());
        assertEquals("Café ", rows.getString(1));
        assertEquals(10, rows.getInt(2));
      }
      String value = "界".repeat(1022) + "😀";
      try (var update = c.prepareStatement("UPDATE scheduler_job_properties SET value=?")) {
        update.setString(1, value);
        assertEquals(1, update.executeUpdate());
      }
      try (var rows = st.executeQuery("SELECT value FROM scheduler_job_properties")) {
        assertTrue(rows.next());
        assertEquals(value, rows.getString(1));
      }
    }
  }

  @Test
  void wideningPropertiesLeavesOperatorFilteredIndexesIntact(@TempDir Path resources)
      throws Exception {
    migrateThrough23(resources);
    try (var connection = newJdbcConnection();
        var st = connection.createStatement()) {
      st.executeUpdate(
          "CREATE INDEX fixture_filtered_value ON scheduler_job_properties (property_key) WHERE value IS NOT NULL");
      assertThrows(SQLException.class, () -> newMigrator().migrate());
      try (var rows =
          st.executeQuery(
              """
          SELECT TYPE_NAME(c.system_type_id),
                 INDEXPROPERTY(c.object_id, 'idx_property_kv', 'IndexId'),
                 INDEXPROPERTY(c.object_id, 'fixture_filtered_value', 'IndexId'),
                 (SELECT COUNT(*) FROM ratchet_schema_version WHERE version='024')
          FROM sys.columns c WHERE c.object_id=OBJECT_ID('scheduler_job_properties') AND c.name='value'
          """)) {
        assertTrue(rows.next());
        assertEquals("varchar", rows.getString(1));
        assertTrue(rows.getInt(2) > 0);
        assertTrue(rows.getInt(3) > 0);
        assertEquals(0, rows.getInt(4));
      }
      st.executeUpdate("DROP INDEX fixture_filtered_value ON scheduler_job_properties");
      assertEquals(
          List.of("024", "025", "026", "027", "028", "029", "030", "031", "032"),
          newMigrator().migrate().applied().stream()
              .map(SchemaMigrator.MigrationScript::version)
              .toList());
    }
  }

  @Test
  void wideningPropertiesRejectsPartiallyConvertedSchema(@TempDir Path resources) throws Exception {
    migrateThrough23(resources);
    try (var connection = newJdbcConnection();
        var st = connection.createStatement()) {
      st.executeUpdate("DROP INDEX idx_property_kv ON scheduler_job_properties");
      st.executeUpdate(
          "ALTER TABLE scheduler_job_properties ALTER COLUMN value NVARCHAR(1024) COLLATE Latin1_General_100_BIN2 NULL");
      var failure = assertThrows(SQLException.class, () -> newMigrator().migrate());
      assertTrue(
          failure.toString().contains("Unexpected scheduler_job_properties schema"),
          failure.toString());
      try (var rows =
          st.executeQuery("SELECT COUNT(*) FROM ratchet_schema_version WHERE version='024'")) {
        assertTrue(rows.next());
        assertEquals(0, rows.getInt(1));
      }
    }
  }

  private static Map<String, String> fixtureStatisticTimes(Statement statement, String table)
      throws SQLException {
    try (var rows =
        statement.executeQuery(
            """
            SELECT s.name, s.has_filter, s.no_recompute, CONVERT(VARCHAR(35), p.last_updated, 126)
            FROM sys.stats s CROSS APPLY sys.dm_db_stats_properties(s.object_id, s.stats_id) p
            WHERE s.object_id = OBJECT_ID('%s') AND s.user_created = 1
            """
                .formatted(table))) {
      Map<String, String> times = new HashMap<>();
      while (rows.next()) {
        String name = rows.getString(1);
        assertEquals(
            name.equals("fixture_predicate") || name.equals("fixture_other_filter"),
            rows.getBoolean(2));
        assertTrue(rows.getBoolean(3));
        times.put(name, rows.getString(4));
      }
      assertEquals(4, times.size());
      return times;
    }
  }

  @Override
  protected DataSource dataSource() {
    return new JdbcDriverDataSource(
        CONTAINER.getJdbcUrl(), CONTAINER.getUsername(), CONTAINER.getPassword());
  }

  @Override
  protected SchemaMigrationDialect dialect() {
    return new SqlserverSchemaMigrationDialect();
  }

  @Override
  protected Object storedId(UUID id) {
    return SqlDialectCodec.SQLSERVER.uuid(id);
  }

  @Override
  protected Connection newJdbcConnection() throws SQLException {
    return DriverManager.getConnection(
        CONTAINER.getJdbcUrl(), CONTAINER.getUsername(), CONTAINER.getPassword());
  }

  // Drop every Ratchet table child-first so foreign keys never block the drop. SQL Server has no
  // "DROP SCHEMA ... CASCADE", so the virgin state is restored table by table.
  private static final List<String> TABLES_CHILD_FIRST =
      List.of(
          "scheduler_partition",
          "scheduler_partition_set",
          "scheduler_business_key_reservation",
          "scheduler_job_queue",
          "scheduler_event_outbox",
          "scheduler_job_tag",
          "scheduler_job_properties",
          "scheduler_job_extension_state",
          "scheduler_job_log",
          "scheduler_job_execution",
          "scheduler_job_completion_receipt",
          "scheduler_resource_waiter",
          "scheduler_resource_permit",
          "scheduler_workflow_condition",
          "scheduler_batch_metrics",
          "scheduler_batch",
          "scheduler_job_archive",
          "scheduler_idempotency_key",
          "scheduler_dlq_alerts",
          "scheduler_job",
          "scheduler_recurring_job_archive",
          "scheduler_recurring_job",
          "scheduler_resource_limit",
          "ratchet_upgrade_check",
          "scheduler_lock",
          "scheduler_node",
          "ratchet_schema_version");

  @Override
  protected void resetDatabase() throws SQLException {
    try (Connection c = newJdbcConnection();
        Statement s = c.createStatement()) {
      for (String table : TABLES_CHILD_FIRST) {
        s.execute("DROP TABLE IF EXISTS dbo." + table);
      }
    }
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "scheduler_job",
        "scheduler_job_queue",
        "scheduler_recurring_job",
        "scheduler_business_key_reservation",
        "scheduler_job_archive",
        "scheduler_recurring_job_archive",
        "scheduler_event_outbox"
      })
  void unicodeMigrationPreservesExistingRowsAndIsNoOpOnRepeat(String table) throws Exception {
    migrateThrough17();
    if (!table.equals("scheduler_business_key_reservation"))
      insertBusinessKeyRow(table, "ascii-key");
    boolean persistedSample;
    BigDecimal persistedSamplePercent;
    int primaryKeyId;
    int statisticsId;
    try (var c = newJdbcConnection();
        var statement = c.createStatement()) {
      statement.executeUpdate(
          """
          ALTER TABLE scheduler_job_queue ALTER COLUMN signal_delivered_by VARCHAR(255)
          COLLATE Latin1_General_100_CS_AS NULL
          """);
      statement.executeUpdate(
          """
          INSERT INTO scheduler_business_key_reservation
            (business_key, owner_job_id, owner_table, held_by_node)
          VALUES ('ascii-key', 0x00000000000000000000000000000001, 'QUEUE', 'ascii-node')
          """);
      statement.executeUpdate(
          "CREATE STATISTICS unicode_key_stats ON scheduler_business_key_reservation (business_key,"
              + " held_by_node) WITH NORECOMPUTE");
      statement.executeUpdate(
          """
          CREATE STATISTICS unicode_sample_stats ON scheduler_business_key_reservation (held_by_node)
          WITH SAMPLE 50 PERCENT, PERSIST_SAMPLE_PERCENT = ON
          """);
      try (var rows =
          statement.executeQuery(
              """
              SELECT s.has_persisted_sample, p.persisted_sample_percent
              FROM sys.stats s
              CROSS APPLY sys.dm_db_stats_properties(s.object_id, s.stats_id) p
              WHERE s.object_id = OBJECT_ID('scheduler_business_key_reservation')
                AND s.name = 'unicode_sample_stats'
              """)) {
        assertTrue(rows.next());
        persistedSample = rows.getBoolean(1);
        persistedSamplePercent = rows.getBigDecimal(2);
        assertTrue(persistedSample);
      }
    }
    var migrator = new SchemaMigrator(dataSource(), dialect());
    assertEquals(
        List.of(
            "018", "019", "020", "021", "022", "023", "024", "025", "026", "027", "028", "029",
            "030", "031", "032"),
        migrator.migrate().applied().stream()
            .map(SchemaMigrator.MigrationScript::version)
            .toList());
    try (var c = newJdbcConnection();
        var statement = c.createStatement()) {
      try (var rows = statement.executeQuery("SELECT business_key FROM " + table)) {
        assertTrue(rows.next());
        assertEquals("ascii-key", rows.getString(1));
        assertFalse(rows.next());
      }
      try (var rows =
          statement.executeQuery(
              "SELECT no_recompute FROM sys.stats WHERE name = 'unicode_key_stats'")) {
        assertTrue(rows.next());
        assertTrue(rows.getBoolean(1));
      }
      try (var rows =
          statement.executeQuery(
              "SELECT business_key, held_by_node FROM scheduler_business_key_reservation")) {
        assertTrue(rows.next());
        assertEquals("ascii-key", rows.getString(1));
        assertEquals("ascii-node", rows.getString(2));
        assertFalse(rows.next());
      }
      try (var rows =
          statement.executeQuery(
              """
              SELECT TYPE_NAME(system_type_id), max_length FROM sys.columns
              WHERE object_id = OBJECT_ID('scheduler_business_key_reservation') AND name = 'business_key'
              """)) {
        assertTrue(rows.next());
        assertEquals("nvarchar", rows.getString(1));
        assertEquals(510, rows.getInt(2));
      }
      try (var rows =
          statement.executeQuery(
              """
              SELECT TYPE_NAME(system_type_id), collation_name FROM sys.columns
              WHERE object_id = OBJECT_ID('scheduler_job_queue') AND name = 'signal_delivered_by'
              """)) {
        assertTrue(rows.next());
        assertEquals("nvarchar", rows.getString(1));
        assertEquals("Latin1_General_100_CS_AS", rows.getString(2));
      }
      try (var rows =
          statement.executeQuery(
              """
              SELECT collation_name, CONVERT(NVARCHAR(128), DATABASEPROPERTYEX(DB_NAME(), 'Collation'))
              FROM sys.columns
              WHERE object_id = OBJECT_ID('scheduler_partition_set') AND name = 'name'
              """)) {
        assertTrue(rows.next());
        assertEquals(rows.getString(2), rows.getString(1));
      }
      try (var rows =
          statement.executeQuery(
              """
              SELECT s.has_persisted_sample, p.persisted_sample_percent
              FROM sys.stats s
              CROSS APPLY sys.dm_db_stats_properties(s.object_id, s.stats_id) p
              WHERE s.object_id = OBJECT_ID('scheduler_business_key_reservation')
                AND s.name = 'unicode_sample_stats'
              """)) {
        assertTrue(rows.next());
        assertEquals(persistedSample, rows.getBoolean(1));
        assertEquals(0, persistedSamplePercent.compareTo(rows.getBigDecimal(2)));
      }
      for (String keyColumn :
          List.of(
              "scheduler_node.node_id",
              "scheduler_lock.lock_name",
              "scheduler_lock.owner_node",
              "scheduler_resource_limit.resource_name",
              "scheduler_recurring_job.business_key",
              "scheduler_recurring_job.resource_name",
              "scheduler_recurring_job.execution_target",
              "scheduler_recurring_job_archive.business_key",
              "scheduler_recurring_job_archive.execution_target",
              "scheduler_job.idempotency_key",
              "scheduler_job.business_key",
              "scheduler_job.resource_name",
              "scheduler_job.execution_target",
              "scheduler_job_queue.business_key",
              "scheduler_job_queue.picked_by",
              "scheduler_job_queue.signal_key",
              "scheduler_job_queue.execution_target",
              "scheduler_business_key_reservation.business_key",
              "scheduler_business_key_reservation.held_by_node",
              "scheduler_job_tag.tag",
              "scheduler_job_execution.node_id",
              "scheduler_job_archive.business_key",
              "scheduler_job_archive.archived_by",
              "scheduler_job_archive.tags",
              "scheduler_resource_permit.resource_name",
              "scheduler_resource_permit.node_id",
              "scheduler_idempotency_key.idempotency_key",
              "scheduler_event_outbox.business_key",
              "scheduler_event_outbox.node_id",
              "scheduler_partition_set.set_key",
              "scheduler_resource_waiter.resource_name")) {
        String[] parts = keyColumn.split("\\.");
        try (var column =
            c.prepareStatement(
                """
                SELECT collation_name FROM sys.columns
                WHERE object_id = OBJECT_ID(?) AND name = ?
                """)) {
          column.setString(1, parts[0]);
          column.setString(2, parts[1]);
          try (var result = column.executeQuery()) {
            assertTrue(result.next(), keyColumn);
            assertEquals("Latin1_General_100_BIN2", result.getString(1), keyColumn);
            assertFalse(result.next(), keyColumn);
          }
        }
      }
      for (String expected :
          List.of(
              "scheduler_node.node_id:128:0",
              "scheduler_lock.lock_name:256:0",
              "scheduler_lock.owner_node:128:0",
              "scheduler_resource_limit.resource_name:200:0",
              "scheduler_resource_limit.description:510:1",
              "scheduler_recurring_job.business_key:510:1",
              "scheduler_recurring_job.resource_name:200:1",
              "scheduler_recurring_job.execution_target:128:1",
              "scheduler_recurring_job.caller_principal:510:1",
              "scheduler_recurring_job_archive.business_key:510:1",
              "scheduler_recurring_job_archive.execution_target:128:1",
              "scheduler_recurring_job_archive.caller_principal:510:1",
              "scheduler_job.idempotency_key:72:0",
              "scheduler_job.business_key:510:1",
              "scheduler_job.resource_name:200:1",
              "scheduler_job.execution_target:128:1",
              "scheduler_job.caller_principal:510:1",
              "scheduler_job_queue.business_key:510:1",
              "scheduler_job_queue.picked_by:128:1",
              "scheduler_job_queue.signal_key:510:1",
              "scheduler_job_queue.signal_delivered_by:510:1",
              "scheduler_job_queue.execution_target:128:1",
              "scheduler_business_key_reservation.business_key:510:0",
              "scheduler_business_key_reservation.held_by_node:128:1",
              "scheduler_job_tag.tag:128:0",
              "scheduler_job_execution.node_id:128:0",
              "scheduler_job_archive.business_key:510:1",
              "scheduler_job_archive.archived_by:128:1",
              "scheduler_job_archive.tags:-1:1",
              "scheduler_resource_permit.resource_name:200:0",
              "scheduler_resource_permit.node_id:128:0",
              "scheduler_idempotency_key.idempotency_key:72:0",
              "scheduler_event_outbox.business_key:510:1",
              "scheduler_event_outbox.node_id:128:1",
              "scheduler_partition_set.set_key:72:0",
              "scheduler_partition_set.name:510:0",
              "scheduler_partition_set.owner_principal:510:1",
              "scheduler_resource_waiter.resource_name:200:0")) {
        String[] parts = expected.split("[:.]");
        try (var column =
            c.prepareStatement(
                """
                SELECT TYPE_NAME(system_type_id), max_length, is_nullable FROM sys.columns
                WHERE object_id = OBJECT_ID(?) AND name = ?
                """)) {
          column.setString(1, parts[0]);
          column.setString(2, parts[1]);
          try (var rows = column.executeQuery()) {
            assertTrue(rows.next(), expected);
            assertEquals("nvarchar", rows.getString(1), expected);
            assertEquals(Integer.parseInt(parts[2]), rows.getInt(2), expected);
            assertEquals(Integer.parseInt(parts[3]), rows.getInt(3), expected);
          }
        }
      }
      try (var rows =
          statement.executeQuery(
              """
              SELECT
                (SELECT object_id FROM sys.key_constraints
                 WHERE parent_object_id = OBJECT_ID('scheduler_node') AND name = 'pk_scheduler_node'),
                (SELECT stats_id FROM sys.stats
                 WHERE object_id = OBJECT_ID('scheduler_business_key_reservation')
                   AND name = 'unicode_key_stats')
              """)) {
        assertTrue(rows.next());
        primaryKeyId = rows.getInt(1);
        statisticsId = rows.getInt(2);
      }
      statement.executeUpdate("DELETE FROM ratchet_schema_version WHERE version = '018'");
    }
    assertEquals(1, migrator.migrate().appliedCount());
    assertEquals(0, migrator.migrate().appliedCount());
    try (var c = newJdbcConnection();
        var statement = c.createStatement();
        var rows =
            statement.executeQuery(
                """
                SELECT
                  (SELECT object_id FROM sys.key_constraints
                   WHERE parent_object_id = OBJECT_ID('scheduler_node') AND name = 'pk_scheduler_node'),
                  (SELECT stats_id FROM sys.stats
                   WHERE object_id = OBJECT_ID('scheduler_business_key_reservation')
                     AND name = 'unicode_key_stats')
                """)) {
      assertTrue(rows.next());
      assertEquals(primaryKeyId, rows.getInt(1));
      assertEquals(statisticsId, rows.getInt(2));
    }
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "scheduler_job",
        "scheduler_job_queue",
        "scheduler_recurring_job",
        "scheduler_business_key_reservation",
        "scheduler_job_archive",
        "scheduler_recurring_job_archive",
        "scheduler_event_outbox"
      })
  void unicodeMigrationRejectsLongBusinessKeyBeforeChangingSchema(String table) throws Exception {
    migrateThrough17();
    insertBusinessKeyRow(table, "x".repeat(255) + " ");
    var failure =
        assertThrows(
            SQLException.class, () -> new SchemaMigrator(dataSource(), dialect()).migrate());
    StringBuilder messages = new StringBuilder();
    for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
      messages.append(cause.getMessage());
    }
    assertTrue(
        messages.toString().contains(table + ".business_key exceeds 255"), messages.toString());
    try (var c = newJdbcConnection();
        var statement = c.createStatement();
        var rows =
            statement.executeQuery(
                "SELECT TYPE_NAME(system_type_id) FROM sys.columns WHERE object_id ="
                    + " OBJECT_ID('scheduler_node') AND name = 'node_id'")) {
      assertTrue(rows.next());
      assertEquals("varchar", rows.getString(1));
    }
  }

  private void insertBusinessKeyRow(String table, String key) throws Exception {
    String id = "0x00000000000000000000000000000001";
    String columns;
    String values;
    switch (table) {
      case "scheduler_job" -> {
        columns = "job_id, job_type, payload, idempotency_key";
        values = id + ", 'SINGLE', N'{}', 'ascii-idem'";
      }
      case "scheduler_job_queue" -> {
        insertBusinessKeyRow("scheduler_job", "parent-key");
        columns = "job_id, job_type, scheduled_time";
        values = id + ", 'SINGLE', SYSUTCDATETIME()";
      }
      case "scheduler_recurring_job" -> {
        columns = "id, cron_expr, next_fire, payload";
        values = id + ", '* * * * *', SYSUTCDATETIME(), N'{}'";
      }
      case "scheduler_recurring_job_archive" -> {
        columns = "id, cron_expr, zone_id, payload, created_at, archive_reason";
        values = id + ", '* * * * *', 'UTC', N'{}', SYSUTCDATETIME(), 'CANCELED'";
      }
      case "scheduler_job_archive" -> {
        columns =
            "archive_id, original_job_id, final_status, job_type, priority,"
                + " original_scheduled_time, original_created_at";
        values = id + ", " + id + ", 'CANCELED', 'SINGLE', 2, SYSUTCDATETIME(), SYSUTCDATETIME()";
      }
      case "scheduler_event_outbox" -> {
        columns = "event_id, event_type, job_id, event_ts, retry_attempt, created_at";
        values = id + ", 'CANCELED', " + id + ", SYSUTCDATETIME(), 0, SYSUTCDATETIME()";
      }
      case "scheduler_business_key_reservation" -> {
        columns = "owner_job_id, owner_table";
        values = id + ", 'QUEUE'";
      }
      default -> throw new IllegalArgumentException(table);
    }
    try (var c = newJdbcConnection();
        var statement =
            c.prepareStatement(
                "INSERT INTO "
                    + table
                    + " (business_key, "
                    + columns
                    + ") VALUES (?, "
                    + values
                    + ")")) {
      statement.setString(1, key);
      statement.executeUpdate();
    }
  }

  @Test
  void unicodeMigrationCanonicalisesResourceReferencesAndDeletesMisCasedPermits() throws Exception {
    migrateThrough17();
    UUID jobId = UUID.randomUUID();
    long claimSeq = 1;
    UUID permitId = ResourcePermitEntity.idFor("gpu", jobId, claimSeq);
    try (var c = newJdbcConnection();
        var statement = c.createStatement()) {
      statement.executeUpdate(
          "INSERT INTO scheduler_resource_limit (resource_name, max_concurrent) VALUES ('GPU', 1)");
      for (String resource : List.of("gpu", "cpu", "GPU")) {
        try (var insert =
            c.prepareStatement(
                """
                INSERT INTO scheduler_job (job_id, job_type, payload, idempotency_key, resource_name)
                VALUES (?, 'SINGLE', N'{}', ?, ?)
                """)) {
          insert.setBytes(
              1,
              UuidByteArrayConverter.toBytes(resource.equals("gpu") ? jobId : UUID.randomUUID()));
          insert.setString(2, resource.equals("GPU") ? "canonical-key" : resource);
          insert.setString(3, resource);
          insert.executeUpdate();
        }
      }
      try (var insert =
          c.prepareStatement(
              """
              INSERT INTO scheduler_job_queue (job_id, job_type, scheduled_time, claim_seq)
              VALUES (?, 'SINGLE', SYSUTCDATETIME(), ?)
              """)) {
        insert.setBytes(1, UuidByteArrayConverter.toBytes(jobId));
        insert.setLong(2, claimSeq);
        insert.executeUpdate();
      }
      statement.executeUpdate(
          """
          INSERT INTO scheduler_recurring_job (id, cron_expr, next_fire, payload, resource_name)
          VALUES (0x00000000000000000000000000000001, '* * * * *', SYSUTCDATETIME(), N'{}', 'gpu')
          """);
      try (var insert =
          c.prepareStatement(
              """
              INSERT INTO scheduler_resource_waiter
                (job_id, resource_name, priority, wait_since, lease_until)
              VALUES (?, 'Gpu', 2, SYSUTCDATETIME(), DATEADD(hour, 1, SYSUTCDATETIME()))
              """)) {
        insert.setBytes(1, UuidByteArrayConverter.toBytes(jobId));
        insert.executeUpdate();
      }
      try (var insert =
          c.prepareStatement(
              """
              INSERT INTO scheduler_resource_permit (id, resource_name, job_id, node_id)
              VALUES (?, 'gpu', ?, 'node-a')
              """)) {
        insert.setBytes(1, UuidByteArrayConverter.toBytes(permitId));
        insert.setBytes(2, UuidByteArrayConverter.toBytes(jobId));
        insert.executeUpdate();
      }
    }
    var migrator = new SchemaMigrator(dataSource(), dialect());
    assertEquals(
        List.of(
            "018", "019", "020", "021", "022", "023", "024", "025", "026", "027", "028", "029",
            "030", "031", "032"),
        migrator.migrate().applied().stream()
            .map(SchemaMigrator.MigrationScript::version)
            .toList());
    for (int pass = 0; pass < 2; pass++) {
      try (var c = newJdbcConnection();
          var statement = c.createStatement()) {
        for (String table :
            List.of("scheduler_job", "scheduler_recurring_job", "scheduler_resource_waiter")) {
          String query = "SELECT resource_name FROM " + table;
          if (table.equals("scheduler_job")) query += " WHERE idempotency_key = 'gpu'";
          try (var rows = statement.executeQuery(query)) {
            assertTrue(rows.next());
            assertEquals("GPU", rows.getString(1), table);
            assertFalse(rows.next());
          }
        }
        for (String resource : List.of("cpu", "GPU")) {
          try (var query =
              c.prepareStatement(
                  "SELECT resource_name FROM scheduler_job WHERE idempotency_key = ?")) {
            query.setString(1, resource.equals("GPU") ? "canonical-key" : resource);
            try (var rows = query.executeQuery()) {
              assertTrue(rows.next());
              assertEquals(resource, rows.getString(1));
              assertFalse(rows.next());
            }
          }
        }
        try (var rows = statement.executeQuery("SELECT COUNT(*) FROM scheduler_resource_permit")) {
          assertTrue(rows.next());
          assertEquals(0, rows.getInt(1));
        }
        if (pass == 0)
          statement.executeUpdate("DELETE FROM ratchet_schema_version WHERE version = '018'");
      }
      assertEquals(pass == 0 ? 1 : 0, migrator.migrate().appliedCount());
    }
  }

  private void migrateThrough23(Path resources) throws Exception {
    resetDatabase();
    String prefix = "sqlserver-v023";
    Path directory = Files.createDirectory(resources.resolve(prefix));
    for (var script : newMigrator().discoverMigrations()) {
      if (script.version().equals("024")) break;
      Files.writeString(
          directory.resolve(Path.of(script.resourceName()).getFileName()), script.sql());
    }
    Thread thread = Thread.currentThread();
    ClassLoader previous = thread.getContextClassLoader();
    try (var loader = new URLClassLoader(new URL[] {resources.toUri().toURL()}, previous)) {
      thread.setContextClassLoader(loader);
      new SchemaMigrator(dataSource(), dialect(), prefix).migrate();
    } finally {
      thread.setContextClassLoader(previous);
    }
  }

  private void migrateThrough17() throws Exception {
    resetDatabase();
    var migrator = new SchemaMigrator(dataSource(), dialect());
    try (var c = newJdbcConnection();
        var statement = c.createStatement()) {
      statement.execute(dialect().createVersionTableSql());
      for (var script : migrator.discoverMigrations()) {
        if (script.version().equals("018")) break;
        boolean result = statement.execute(script.sql());
        while (result || statement.getUpdateCount() != -1) {
          if (result) statement.getResultSet().close();
          result = statement.getMoreResults();
        }
        try (var record = c.prepareStatement(dialect().recordVersionSql())) {
          record.setString(1, script.version());
          record.setString(2, script.description());
          record.setString(3, script.checksum());
          record.executeUpdate();
        }
      }
    }
  }
}
