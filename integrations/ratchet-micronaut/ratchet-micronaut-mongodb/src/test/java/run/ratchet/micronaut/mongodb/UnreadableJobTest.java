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
package run.ratchet.micronaut.mongodb;

import static com.mongodb.client.model.Filters.eq;
import static com.mongodb.client.model.Updates.set;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import io.micronaut.context.ApplicationContext;
import java.time.Duration;
import java.time.Instant;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Predicate;
import org.bson.Document;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;
import run.ratchet.api.JobSchedulerService;
import run.ratchet.api.event.JobDlqEvent;

/** A job whose stored data cannot be read waits for a limited time and then ends. */
@Testcontainers
class UnreadableJobTest {
  private static final int LIMIT_SECONDS = 3;

  @Container static final MongoDBContainer MONGO = new MongoDBContainer("mongo:7").withReplicaSet();

  private static final List<UUID> DEAD_LETTERS = new CopyOnWriteArrayList<>();
  private static ApplicationContext context;
  private static JobSchedulerService scheduler;
  private static MongoCollection<Document> jobs;

  /** Job code must be in a public class. */
  public static final class Jobs {
    private Jobs() {}

    public static String produce() {
      return "result";
    }

    public static void consume(String value) {}
  }

  @BeforeAll
  static void start() {
    String uri = MONGO.getConnectionString();
    int query = uri.indexOf('?');
    String address = (query < 0 ? uri : uri.substring(0, query)).replaceAll("/+$", "");
    String parameters = query < 0 ? "" : uri.substring(query + 1) + "&";
    context =
        ApplicationContext.builder()
            .environments("test")
            .properties(
                Map.of(
                    "mongodb.uri",
                    address + "/unreadable?" + parameters + "uuidRepresentation=standard",
                    "ratchet.allowed-packages",
                    "run.ratchet.micronaut.mongodb",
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
    jobs =
        context.getBean(MongoClient.class).getDatabase("unreadable").getCollection("scheduler_job");
  }

  @AfterAll
  static void stop() {
    if (context != null) context.close();
  }

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      value = {"payload|[1, 2]", "payload|{\"target\": ", "backoff_policy|FIBONACCI"})
  void endsInTheDeadLetterQueueAfterTheLimit(String field, String value) throws Exception {
    UUID id = scheduler.schedule(Duration.ofDays(1), MongoTestJob::execute).submit().id();
    update(id, field, value);

    update(id, "scheduled_time", new Date());
    Document waiting =
        await(
            id,
            job -> job.getDate("target_missing_since") != null,
            "The first claim did not store the time");
    assertEquals("PENDING", waiting.getString("status"));
    assertEquals(0, waiting.getInteger("attempts"));
    assertUsefulError(waiting);

    Thread.sleep(Duration.ofSeconds(LIMIT_SECONDS).plusMillis(500).toMillis());
    update(id, "scheduled_time", new Date());
    assertUsefulError(
        await(
            id,
            job -> "FAILED".equals(job.getString("status")),
            "The job did not end after the limit"));
    await(id, job -> DEAD_LETTERS.contains(id), "No dead-letter event");

    assertTrue(scheduler.retryJob(id));
    assertTrue(scheduler.cancelJob(id));
    assertEquals("CANCELED", jobs.find(eq("_id", id)).first().getString("status"));
  }

  @Test
  void aFollowUpWithAWrongTypeDoesNotBlockTheJobBeforeIt() throws Exception {
    UUID canceled =
        scheduler
            .schedule(Duration.ofDays(1), MongoTestJob::execute)
            .then(MongoTestJob::execute)
            .submit()
            .id();
    UUID canceledNext = followUpOf(canceled);
    update(canceledNext, "params", "not a document");
    assertTrue(scheduler.cancelJob(canceled));
    assertEquals("CANCELED", jobs.find(eq("_id", canceledNext)).first().getString("status"));

    UUID first =
        scheduler
            .schedule(Duration.ofDays(1), Jobs::produce)
            .thenWithResult(Jobs::consume)
            .submit()
            .id();
    UUID next = followUpOf(first);
    update(next, "params", "not a document");
    update(first, "scheduled_time", new Date());
    await(first, job -> "SUCCEEDED".equals(job.getString("status")), "The success was not stored");
    assertUsefulError(
        await(
            next,
            job -> job.getDate("target_missing_since") != null,
            "The follow-up was not given back"));
  }

  private static UUID followUpOf(UUID id) {
    return jobs.find(eq("depends_on", id)).first().get("_id", UUID.class);
  }

  private static void assertUsefulError(Document job) {
    String error = job.getString("last_error");
    assertTrue(error.contains("The stored data of this job cannot be read"), error);
    assertTrue(error.contains("-> caused by"), error);
  }

  private static void update(UUID id, String field, Object value) {
    assertEquals(1, jobs.updateOne(eq("_id", id), set(field, value)).getModifiedCount());
  }

  private static Document await(UUID id, Predicate<Document> check, String message)
      throws InterruptedException {
    Instant deadline = Instant.now().plusSeconds(60);
    while (true) {
      Document job = jobs.find(eq("_id", id)).first();
      if (check.test(job)) return job;
      assertTrue(Instant.now().isBefore(deadline), message);
      Thread.sleep(200);
    }
  }
}
