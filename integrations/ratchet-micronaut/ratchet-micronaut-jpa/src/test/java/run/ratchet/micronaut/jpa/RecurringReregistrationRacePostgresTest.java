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
package run.ratchet.micronaut.jpa;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.micronaut.context.ApplicationContext;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import run.ratchet.api.JobOptions;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobSchedulerService;

/** Re-registration computes a fresh fire time when another writer changes the schedule. */
@Testcontainers
@Tag("postgresql-boot")
class RecurringReregistrationRacePostgresTest {
  private static final String CRON_A = "0 0 0 1 1 ?";
  private static final String CRON_B = "0 0 0 1 7 ?";
  private static final Instant PAST = Instant.parse("2000-01-01T00:00:00Z");

  @Container
  static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:16-alpine");

  private static ApplicationContext context;
  private static JobSchedulerService scheduler;

  public static void execute() {}

  @BeforeAll
  static void start() {
    context =
        ApplicationContext.builder()
            .environments("test")
            .properties(
                Map.of(
                    "datasources.default.url",
                    POSTGRES.getJdbcUrl(),
                    "datasources.default.username",
                    POSTGRES.getUsername(),
                    "datasources.default.password",
                    POSTGRES.getPassword(),
                    "datasources.default.driver-class-name",
                    "org.postgresql.Driver",
                    "jpa.default.properties.hibernate.hbm2ddl.auto",
                    "validate",
                    "ratchet.allowed-packages",
                    "run.ratchet.micronaut.jpa",
                    "ratchet.schema.auto-migrate",
                    true))
            .start();
    scheduler = context.getBean(JobSchedulerService.class);
  }

  @AfterAll
  static void stop() {
    if (context != null) context.close();
  }

  @Test
  void restoresCronWithItsNextFireAfterConcurrentScheduleChange() throws Exception {
    Instant started = Instant.now();
    UUID id = register(JobPriority.NORMAL);
    try (var observer = connect()) {
      pauseWithPastFire(observer, id);
      var executor = Executors.newSingleThreadExecutor();
      try (var writer = connect()) {
        writer.setAutoCommit(false);
        try {
          changeSchedule(writer, id);
          var registration = executor.submit(() -> register(JobPriority.HIGH));
          awaitBlockedUpdate(observer, registration);
          writer.commit();
          assertEquals(id, registration.get(10, TimeUnit.SECONDS));
        } finally {
          writer.rollback();
        }
      } finally {
        executor.shutdownNow();
      }
      assertRestoredSchedule(observer, id, started);
    }
  }

  private static UUID register(JobPriority priority) {
    return scheduler
        .scheduleRecurring(CRON_A, ZoneOffset.UTC, RecurringReregistrationRacePostgresTest::execute)
        .withBusinessKey("recurring-reregistration-race")
        .withOptions(JobOptions.defaults().withPriority(priority))
        .submit()
        .id();
  }

  private static Connection connect() throws SQLException {
    return DriverManager.getConnection(
        POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
  }

  private static void pauseWithPastFire(Connection connection, UUID id) throws SQLException {
    try (var statement =
        connection.prepareStatement(
            """
            UPDATE scheduler_recurring_job
            SET is_paused = true, paused_at = now(), next_fire = ?
            WHERE id = ?
            """)) {
      statement.setTimestamp(1, Timestamp.from(PAST));
      statement.setObject(2, id);
      assertEquals(1, statement.executeUpdate());
    }
  }

  private static void changeSchedule(Connection writer, UUID id) throws SQLException {
    try (var statement =
        writer.prepareStatement(
            """
            UPDATE scheduler_recurring_job
            SET cron_expr = ?, next_fire = now() + interval '1 year'
            WHERE id = ?
            """)) {
      statement.setString(1, CRON_B);
      statement.setObject(2, id);
      assertEquals(1, statement.executeUpdate());
    }
  }

  private static void awaitBlockedUpdate(Connection observer, Future<UUID> registration)
      throws Exception {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    var waiting = new ArrayList<String>();
    try (var statement =
        observer.prepareStatement(
            """
            SELECT query FROM pg_stat_activity
            WHERE datname = current_database() AND wait_event_type = 'Lock'
            """)) {
      do {
        waiting.clear();
        try (var rows = statement.executeQuery()) {
          while (rows.next()) {
            String query = rows.getString(1).stripLeading();
            if (query.startsWith("UPDATE scheduler_recurring_job SET")) return;
            waiting.add(query);
          }
        }
        try {
          registration.get(25, TimeUnit.MILLISECONDS);
          fail("Registration completed before the row lock was released");
        } catch (TimeoutException expected) {
          // Poll again while registration is running.
        }
      } while (System.nanoTime() < deadline);
    }
    fail("No recurring update blocked on the row lock. Waiting queries: " + waiting);
  }

  private static void assertRestoredSchedule(Connection connection, UUID id, Instant started)
      throws SQLException {
    try (var statement =
        connection.prepareStatement(
            "SELECT cron_expr, next_fire FROM scheduler_recurring_job WHERE id = ?")) {
      statement.setObject(1, id);
      try (var rows = statement.executeQuery()) {
        assertTrue(rows.next());
        assertEquals(CRON_A, rows.getString(1));
        Instant nextFire = rows.getTimestamp(2).toInstant();
        assertNotEquals(PAST, nextFire);
        assertTrue(nextFire.isAfter(started), "Expected a future fire time, got " + nextFire);
        var utc = nextFire.atOffset(ZoneOffset.UTC);
        assertEquals(1, utc.getDayOfYear());
        assertEquals(LocalTime.MIDNIGHT, utc.toLocalTime());
      }
    }
  }
}
