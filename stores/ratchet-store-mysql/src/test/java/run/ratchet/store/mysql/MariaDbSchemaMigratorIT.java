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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import jakarta.persistence.Persistence;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.RecurringMisfirePolicy;
import run.ratchet.api.RecurringOverlapPolicy;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.migration.SchemaMigrator;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.tck.store.JdbcDriverDataSource;

@Testcontainers
class MariaDbSchemaMigratorIT {

  private static final String ORIGINAL_V001_CHECKSUM =
      "0b339e555cddc589c0844184a04e2eff8f803bc7d1ef18a695b02dacb1224112";

  @Container
  private static final GenericContainer<?> MARIADB =
      new GenericContainer<>(DockerImageName.parse("mariadb:10.11"))
          .withEnv("MARIADB_ROOT_PASSWORD", "ratchet")
          .withEnv("MARIADB_ROOT_HOST", "%")
          .withExposedPorts(3306);

  @Test
  void startupAndRestartKeepTheOriginalBaselineChecksum() throws Exception {
    DataSource dataSource = newDatabase("migration_startup");
    var migrator = new SchemaMigrator(dataSource, new MysqlSchemaMigrationDialect());
    var first = migrator.migrate();

    assertFalse(first.applied().isEmpty());
    assertEquals(0, first.skippedCount());
    assertTraceColumn(dataSource);

    try (var connection = dataSource.getConnection();
        var statement = connection.createStatement();
        var result =
            statement.executeQuery(
                "SELECT checksum FROM ratchet_schema_version WHERE version = '001'")) {
      assertTrue(result.next());
      assertEquals(ORIGINAL_V001_CHECKSUM, result.getString(1));
      assertFalse(result.next());
    }

    var restart = new SchemaMigrator(dataSource, new MysqlSchemaMigrationDialect()).migrate();
    assertEquals(0, restart.appliedCount());
    assertEquals(first.appliedCount(), restart.skippedCount());
    assertEquals(first.appliedCount(), migrator.validate().validated().size());
  }

  @Test
  void consolidatedSchemaKeepsTheTraceColumnNullable() throws Exception {
    DataSource dataSource = newDatabase("manual_setup");
    installConsolidatedSchema(dataSource);
    assertTraceColumn(dataSource);
  }

  @Test
  void preservesLongArchiveTagsWhenAdoptingConsolidatedSchema() throws Exception {
    DataSource dataSource = newDatabase("archive_tags");
    installConsolidatedSchema(dataSource);
    MysqlSchemaMigratorIT.assertArchiveTagsSurviveMigration(dataSource);
  }

  private void installConsolidatedSchema(DataSource dataSource) throws Exception {
    try (var input = getClass().getClassLoader().getResourceAsStream("ddl/mysql-schema.sql");
        var connection = dataSource.getConnection();
        var statement = connection.createStatement()) {
      assertNotNull(input);
      statement.execute(new String(input.readAllBytes(), StandardCharsets.UTF_8));
    }
  }

  @Test
  void recurringRegistrationAndUpdatesBindJsonAsText() throws Exception {
    DataSource dataSource = newDatabase("recurring_payload");
    new SchemaMigrator(dataSource, new MysqlSchemaMigrationDialect()).migrate();
    try (var emf =
            Persistence.createEntityManagerFactory(
                "ratchet-mysql-tck", Map.of("jakarta.persistence.nonJtaDataSource", dataSource));
        var em = emf.createEntityManager()) {
      var ctx = new MysqlStoreContext(em, null);
      var recurring =
          new MysqlRecurringJobOperations(
              ctx, new MysqlBusinessKeyReservations(ctx), new MysqlTagOperations(ctx), jobs -> {});
      UUID id = UUID.randomUUID();
      var original = definition(id, "été", "original", null);
      em.getTransaction().begin();
      try {
        assertEquals(id, recurring.createRecurring(original, List.of("old")));
        assertEquals(original.payload(), recurring.getRecurring(id).orElseThrow().payload());

        var replacement = definition(id, "東京", "replacement", original.payload());
        Instant advanced = original.nextFire().plusSeconds(60);
        recurring.advanceNextFire(id, advanced);
        assertTrue(recurring.updateRecurring(id, replacement, List.of("billing")));
        var updated = recurring.getRecurring(id).orElseThrow();
        assertEquals(advanced, updated.nextFire());
        assertEquals(replacement.payload(), updated.payload());
        assertEquals(original.payload(), updated.onSuccessPayload());
        assertEquals("replacement", updated.executionTarget());

        em.createNativeQuery("UPDATE scheduler_recurring_job SET cron_expr = '0 15 * * * ?'")
            .executeUpdate();
        assertTrue(
            recurring.updateRecurringPreservingExecutionTarget(id, original, List.of("billing")));
        var preserved = recurring.getRecurring(id).orElseThrow();
        assertEquals(original.cronExpr(), preserved.cronExpr());
        assertEquals(original.nextFire(), preserved.nextFire());
        assertEquals(original.payload(), preserved.payload());
        assertNull(preserved.onSuccessPayload());
        assertEquals("replacement", preserved.executionTarget());

        assertTrue(recurring.replaceRecurringTags(preserved, List.of("reports")).isPresent());
        assertEquals(
            List.of("reports"),
            em.createNativeQuery("SELECT tag FROM scheduler_job_tag").getResultList());
        em.getTransaction().commit();
      } finally {
        if (em.getTransaction().isActive()) em.getTransaction().rollback();
      }
    }
  }

  private static RecurringJobDefinition definition(
      UUID id, String argument, String target, JobPayload onSuccess) {
    // The MySQL driver sends whole seconds to this MariaDB version.
    Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
    return new RecurringJobDefinition(
        id,
        "0 * * * * ?",
        "UTC",
        now.plusSeconds(60),
        false,
        null,
        0,
        0,
        BackoffPolicy.NONE,
        0,
        60,
        new JobPayload("test.Job", "run", "(Ljava/lang/String;)V", true, List.of(argument), null),
        onSuccess,
        null,
        null,
        null,
        target,
        now,
        null,
        false,
        RecurringMisfirePolicy.defaults(),
        RecurringOverlapPolicy.ALLOW);
  }

  private static DataSource newDatabase(String name) throws Exception {
    try (var connection = dataSource("mysql").getConnection();
        var statement = connection.createStatement()) {
      statement.execute("CREATE DATABASE " + name);
    }
    return dataSource(name);
  }

  private static DataSource dataSource(String name) {
    String url =
        "jdbc:mysql://"
            + MARIADB.getHost()
            + ":"
            + MARIADB.getMappedPort(3306)
            + "/"
            + name
            + "?allowMultiQueries=true&connectionTimeZone=UTC";
    return new JdbcDriverDataSource(url, "root", "ratchet");
  }

  private static void assertTraceColumn(DataSource dataSource) throws Exception {
    try (var connection = dataSource.getConnection();
        var statement = connection.createStatement()) {
      statement.executeUpdate(
          """
          INSERT INTO scheduler_job
            (job_id, job_type, payload, idempotency_key, created_at, trace_context)
          VALUES
            (UNHEX('00000000000000000000000000000001'), 'SINGLE', '{}', 'absent-trace',
                CURRENT_TIMESTAMP, NULL),
            (UNHEX('00000000000000000000000000000002'), 'SINGLE', '{}', 'with-trace',
                CURRENT_TIMESTAMP, '{"traceparent":"00-test"}')
          """);
      try (var result =
          statement.executeQuery("SELECT trace_id_extracted FROM scheduler_job ORDER BY job_id")) {
        assertTrue(result.next());
        assertNull(result.getString(1));
        assertTrue(result.next());
        assertEquals("00-test", result.getString(1));
        assertFalse(result.next());
      }
    }
  }
}
