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
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.micronaut.context.ApplicationContext;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import run.ratchet.api.JobDetail;
import run.ratchet.api.JobFilter;
import run.ratchet.api.JobQueryService;
import run.ratchet.api.JobSchedulerService;
import run.ratchet.api.JobSummary;

/** A follow-up step whose stored data cannot be read does not block the job before it. */
@Testcontainers
@Tag("postgresql-boot")
class UnreadableFollowUpPostgresTest {
  private static final int LIMIT_SECONDS = 3;

  @Container
  static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:16-alpine");

  private static ApplicationContext context;
  private static JobSchedulerService scheduler;
  private static JobQueryService queries;

  /** Job code must be in a public class. */
  public static final class Jobs {
    private Jobs() {}

    public static void execute() {}

    public static void fail() {
      throw new IllegalStateException("planned failure");
    }

    public static String produce() {
      return "result";
    }

    public static String relay(String value) {
      return value;
    }

    public static void consume(String value) {}
  }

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
    queries = context.getBean(JobQueryService.class);
  }

  @AfterAll
  static void stop() {
    if (context != null) context.close();
  }

  @Test
  void cancelsAJobWhoseFollowUpCannotBeRead() throws Exception {
    UUID first =
        scheduler.schedule(Duration.ofDays(1), Jobs::execute).then(Jobs::execute).submit().id();
    UUID next = damage(followUpOf(first));

    assertTrue(scheduler.cancelJob(first));
    assertEquals("CANCELED", terminalStatus(first));
    assertEquals("CANCELED", terminalStatus(next));
  }

  @Test
  void cancelsAJobWhoseBranchCannotBeRead() throws Exception {
    UUID first =
        scheduler
            .schedule(Duration.ofDays(1), Jobs::execute)
            .thenOnSuccess(Jobs::execute)
            .submit()
            .id();
    UUID branch = damage(followUpOf(first));

    assertTrue(scheduler.cancelJob(first));
    assertEquals("CANCELED", terminalStatus(first));
    assertEquals("CANCELED", terminalStatus(branch));
  }

  @Test
  void storesTheSuccessOfAJobWhoseFollowUpCannotBeRead() throws Exception {
    UUID first =
        scheduler.schedule(Duration.ofDays(1), Jobs::execute).then(Jobs::execute).submit().id();
    UUID next = damage(followUpOf(first));

    runNow(first);
    awaitTerminal(first, "SUCCEEDED");
    endsAfterTheLimit(next);
  }

  @Test
  void storesTheSuccessOfAJobWhoseResultStepCannotBeRead() throws Exception {
    UUID first =
        scheduler
            .schedule(Duration.ofDays(1), Jobs::produce)
            .thenWithResult(Jobs::consume)
            .submit()
            .id();
    UUID next = followUpOf(first);
    String payload = read("SELECT payload::text FROM scheduler_job WHERE job_id = ?", next);
    damage(next);

    runNow(first);
    awaitTerminal(first, "SUCCEEDED");
    awaitGivenBack(next);
    update(
        "UPDATE scheduler_job SET payload = '"
            + payload.replace("'", "''")
            + "'::jsonb WHERE job_id = ?",
        next);
    runNow(next);
    awaitTerminal(next, "FAILED");
    String error = read("SELECT terminal_error FROM scheduler_job WHERE job_id = ?", next);
    assertTrue(error.contains("The earlier job's result was unavailable"), error);
  }

  @Test
  void storesTheFailureOfAJobWhoseFollowUpCannotBeRead() throws Exception {
    UUID first =
        scheduler
            .schedule(Duration.ofDays(1), Jobs::fail)
            .withMaxRetries(0)
            .then(Jobs::execute)
            .submit()
            .id();
    UUID next = damage(followUpOf(first));

    runNow(first);
    awaitTerminal(first, "FAILED");
    assertEquals("CANCELED", terminalStatus(next));
  }

  @Test
  void endsAChainWhoseMiddleStepCannotBeRead() throws Exception {
    UUID first =
        scheduler
            .schedule(Duration.ofDays(1), Jobs::produce)
            .thenWithResult(Jobs::relay)
            .thenWithResult(Jobs::consume)
            .submit()
            .id();
    UUID middle = damage(followUpOf(first));
    UUID last = followUpOf(middle);

    runNow(first);
    awaitTerminal(first, "SUCCEEDED");
    endsAfterTheLimit(middle);
    awaitTerminal(last, "CANCELED");
  }

  @Test
  void endsAJobAndItsFollowUpWhenNeitherCanBeRead() throws Exception {
    UUID first =
        scheduler.schedule(Duration.ofDays(1), Jobs::execute).then(Jobs::execute).submit().id();
    UUID next = damage(followUpOf(first));
    damage(first);

    runNow(first);
    endsAfterTheLimit(first);
    awaitTerminal(next, "CANCELED");
  }

  /** Waits until the first claim gives the job back, then claims it again after the limit. */
  @Test
  void listsAJobThatCannotBeRead() throws Exception {
    UUID readable = submitTagged("list-unreadable");
    UUID unreadable = damage(submitTagged("list-unreadable"));

    var page = queries.findJobs(JobFilter.builder().tags("list-unreadable").build(), 10, 0);

    assertEquals(2, page.items().size());
    assertFalse(summaryOf(page.items(), readable).dataUnreadable());
    JobSummary summary = summaryOf(page.items(), unreadable);
    assertTrue(summary.dataUnreadable());
    assertEquals(List.of("list-unreadable"), summary.tags());
  }

  @Test
  void showsTheDetailOfAJobThatCannotBeRead() throws Exception {
    UUID id = damage(submitTagged("detail-unreadable"));

    JobDetail detail = queries.getJobDetail(id).orElseThrow();

    assertEquals(id, detail.summary().id());
    assertTrue(detail.summary().dataUnreadable());
    assertNull(detail.params());
    assertNull(detail.jobResult());
  }

  @Test
  void showsTheDetailOfAJobWhoseFollowUpCannotBeRead() throws Exception {
    UUID first =
        scheduler.schedule(Duration.ofDays(1), Jobs::execute).then(Jobs::execute).submit().id();
    UUID next = damage(followUpOf(first));

    JobDetail detail = queries.getJobDetail(first).orElseThrow();

    assertFalse(detail.summary().dataUnreadable());
    assertEquals(List.of(next), detail.dependantJobIds());
  }

  @Test
  void listsAFollowUpThatCannotBeRead() throws Exception {
    UUID first =
        scheduler.schedule(Duration.ofDays(1), Jobs::execute).then(Jobs::execute).submit().id();
    UUID next = damage(followUpOf(first));

    var page = queries.getDependants(first, 10, 0);

    assertEquals(List.of(next), page.items().stream().map(JobSummary::id).toList());
    assertTrue(page.items().get(0).dataUnreadable());
  }

  private static UUID submitTagged(String tag) {
    return scheduler.schedule(Duration.ofDays(1), Jobs::execute).withTags(tag).submit().id();
  }

  private static JobSummary summaryOf(List<JobSummary> items, UUID id) {
    return items.stream().filter(item -> item.id().equals(id)).findFirst().orElseThrow();
  }

  private static void endsAfterTheLimit(UUID id) throws Exception {
    awaitGivenBack(id);
    Thread.sleep(Duration.ofSeconds(LIMIT_SECONDS).plusMillis(500).toMillis());
    runNow(id);
    awaitTerminal(id, "FAILED");
  }

  private static void awaitGivenBack(UUID id) throws Exception {
    await(
        () ->
            read("SELECT target_missing_since FROM scheduler_job_queue WHERE job_id = ?", id)
                != null,
        () -> "The first claim did not give the job back; queue status " + queueStatus(id));
  }

  private static UUID followUpOf(UUID id) throws SQLException {
    return UUID.fromString(read("SELECT job_id FROM scheduler_job WHERE depends_on = ?", id));
  }

  private static UUID damage(UUID id) throws SQLException {
    update("UPDATE scheduler_job SET payload = '[1, 2]'::jsonb WHERE job_id = ?", id);
    return id;
  }

  private static void runNow(UUID id) throws SQLException {
    update("UPDATE scheduler_job_queue SET scheduled_time = now() WHERE job_id = ?", id);
  }

  private static void awaitTerminal(UUID id, String status) throws Exception {
    await(
        () -> status.equals(terminalStatus(id)),
        () -> "Job " + id + " did not end " + status + "; queue status " + queueStatus(id));
  }

  private static String terminalStatus(UUID id) throws SQLException {
    return read("SELECT terminal_status FROM scheduler_job WHERE job_id = ?", id);
  }

  private static String queueStatus(UUID id) {
    try {
      return read("SELECT status FROM scheduler_job_queue WHERE job_id = ?", id);
    } catch (SQLException e) {
      return e.toString();
    }
  }

  private interface Check {
    boolean passes() throws Exception;
  }

  private static void await(Check check, Supplier<String> message) throws Exception {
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
        var statement = connection.prepareStatement(sql)) {
      statement.setObject(1, id);
      assertEquals(1, statement.executeUpdate());
    }
  }

  private static String read(String sql, UUID id) throws SQLException {
    try (var connection =
            DriverManager.getConnection(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
        var statement = connection.prepareStatement(sql)) {
      statement.setObject(1, id);
      try (var rows = statement.executeQuery()) {
        return rows.next() ? rows.getString(1) : null;
      }
    }
  }
}
