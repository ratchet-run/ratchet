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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.micronaut.context.ApplicationContext;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import run.ratchet.api.JobBuilder;
import run.ratchet.api.JobOptions;
import run.ratchet.api.JobSchedulerService;
import run.ratchet.api.event.JobDlqEvent;

/** A job whose stored data cannot be read waits for a limited time and then ends. */
@Testcontainers
@Tag("postgresql-boot")
class UnreadableJobPostgresTest {
  private static final int LIMIT_SECONDS = 3;

  @Container
  static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:16-alpine");

  private static final List<UUID> DEAD_LETTERS = new CopyOnWriteArrayList<>();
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
                    "ratchet.execution.missing-target-grace-seconds",
                    LIMIT_SECONDS,
                    "ratchet.schema.auto-migrate",
                    true))
            .start();
    scheduler = context.getBean(JobSchedulerService.class);
    scheduler.addEventListener(
        event -> {
          if (event instanceof JobDlqEvent dlq) DEAD_LETTERS.add(dlq.getJobId());
        });
  }

  @AfterAll
  static void stop() {
    if (context != null) context.close();
  }

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      value = {
        "payload|[1, 2]",
        "payload|{\"target\": 5, \"args\": \"x\"}",
        "params|{\"limit\": 5}"
      })
  void endsInTheDeadLetterQueueAfterTheLimit(String column, String value) throws Exception {
    UUID id = submitForTomorrow();
    update("UPDATE scheduler_job SET " + column + " = '" + value + "'::jsonb", id);

    update("UPDATE scheduler_job_queue SET scheduled_time = now()", id);
    await(
        () -> read("SELECT target_missing_since FROM scheduler_job_queue", id) != null,
        "The first claim did not store the time");
    assertEquals("PENDING", read("SELECT status FROM scheduler_job_queue", id));
    assertEquals("0", read("SELECT attempts FROM scheduler_job_queue", id));
    assertUsefulError(read("SELECT last_error FROM scheduler_job_queue", id));
    assertFalse(DEAD_LETTERS.contains(id));

    Thread.sleep(Duration.ofSeconds(LIMIT_SECONDS).plusMillis(500).toMillis());
    update("UPDATE scheduler_job_queue SET scheduled_time = now()", id);
    await(
        () -> "FAILED".equals(read("SELECT terminal_status FROM scheduler_job", id)),
        "The job did not end after the limit");
    assertUsefulError(read("SELECT terminal_error FROM scheduler_job", id));
    await(() -> DEAD_LETTERS.contains(id), "No dead-letter event");

    assertFalse(scheduler.cancelJob(id));
    assertTrue(scheduler.retryJob(id));
    assertTrue(scheduler.cancelJob(id));
    assertEquals("CANCELED", read("SELECT terminal_status FROM scheduler_job", id));
  }

  @Test
  void canBePausedResumedAndCanceledByItsId() throws Exception {
    UUID id = submitForTomorrow();
    update("UPDATE scheduler_job SET payload = '[1, 2]'::jsonb", id);

    assertTrue(scheduler.pauseJob(id));
    assertEquals("PAUSED", read("SELECT status FROM scheduler_job_queue", id));
    assertTrue(scheduler.resumeJob(id));
    assertEquals("PENDING", read("SELECT status FROM scheduler_job_queue", id));

    var refused =
        assertThrows(
            IllegalStateException.class,
            () ->
                scheduler.replace(
                    id,
                    Duration.ofDays(1),
                    UnreadableJobPostgresTest::execute,
                    JobOptions.defaults()));
    assertTrue(refused.getMessage().contains("Cancel the job by its ID"), refused.getMessage());

    assertTrue(scheduler.cancelJob(id));
    assertEquals("CANCELED", read("SELECT terminal_status FROM scheduler_job", id));
  }

  @Test
  void timesOutAndTakesASignalWhileItWaits() throws Exception {
    UUID expiring =
        waitForSignal(
            scheduler.enqueue(UnreadableJobPostgresTest::execute),
            "expiring",
            Duration.ofSeconds(5));
    // Due tomorrow, so no worker can claim it once the signal makes it PENDING.
    UUID signaled =
        waitForSignal(
            scheduler.schedule(Duration.ofDays(1), UnreadableJobPostgresTest::execute),
            "signaled",
            Duration.ofDays(1));
    update("UPDATE scheduler_job SET payload = '[1, 2]'::jsonb", expiring);
    update("UPDATE scheduler_job SET payload = '[1, 2]'::jsonb", signaled);

    assertEquals(1, scheduler.deliverSignal(signaled, "go"));
    assertEquals("PENDING", read("SELECT status FROM scheduler_job_queue", signaled));
    await(
        () -> "FAILED".equals(read("SELECT terminal_status FROM scheduler_job", expiring)),
        "The signal timeout did not end the job");
    assertEquals("PENDING", read("SELECT status FROM scheduler_job_queue", signaled));
    assertNull(read("SELECT target_missing_since FROM scheduler_job_queue", signaled));
  }

  private static void assertUsefulError(String error) {
    assertTrue(error.contains("The stored data of this job cannot be read"), error);
    assertTrue(error.contains("deserialization error"), error);
  }

  private static UUID submitForTomorrow() {
    return scheduler.schedule(Duration.ofDays(1), UnreadableJobPostgresTest::execute).submit().id();
  }

  private static UUID waitForSignal(JobBuilder job, String key, Duration timeout) {
    return job.withMaxRetries(0).awaitSignal(key, timeout).submit().id();
  }

  private interface Check {
    boolean passes() throws Exception;
  }

  private static void await(Check check, String message) throws Exception {
    Instant deadline = Instant.now().plusSeconds(60);
    while (!check.passes()) {
      assertTrue(Instant.now().isBefore(deadline), message);
      Thread.sleep(200);
    }
  }

  private static void update(String sql, UUID id) throws SQLException {
    try (var connection =
            DriverManager.getConnection(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
        var statement = connection.prepareStatement(sql + " WHERE job_id = ?")) {
      statement.setObject(1, id);
      assertEquals(1, statement.executeUpdate());
    }
  }

  private static String read(String sql, UUID id) throws SQLException {
    try (var connection =
            DriverManager.getConnection(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
        var statement = connection.prepareStatement(sql + " WHERE job_id = ?")) {
      statement.setObject(1, id);
      try (var rows = statement.executeQuery()) {
        return rows.next() ? rows.getString(1) : null;
      }
    }
  }
}
