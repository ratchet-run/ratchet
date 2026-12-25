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
package example.ratchet.mongo;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.data.mongodb.MongoDatabaseFactory;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.testcontainers.mongodb.MongoDBContainer;
import run.ratchet.api.JobHandle;
import run.ratchet.api.JobQueryService;
import run.ratchet.api.JobSchedulerService;
import run.ratchet.api.JobStatus;
import run.ratchet.consumer.mongodb.MongoDatabase;
import run.ratchet.ri.core.RatchetRuntime;

class MongoConsumerTest {

  @Test
  void bootManagedMongoDatabaseRunsRatchetJobsInTheSelectedDatabase() {
    try (MongoDBContainer database = MongoDatabase.create()) {
      database.start();
      try (var context = application(database)) {
        MongoConsumerService service = context.getBean(MongoConsumerService.class);
        MongoTemplate mongoTemplate = context.getBean(MongoTemplate.class);
        MongoDatabaseFactory databaseFactory = context.getBean(MongoDatabaseFactory.class);

        assertThat(mongoTemplate.getMongoDatabaseFactory()).isSameAs(databaseFactory);
        assertThat(context.getBeansOfType(MongoClient.class)).hasSize(1);
        assertThat(mongoTemplate.getDb().getName()).isEqualTo("ratchet_consumer");
        assertThat(databaseFactory.getMongoDatabase().getName()).isEqualTo("ratchet_consumer");

        String id = "job-" + System.nanoTime();
        JobHandle handle = service.submit(id);
        await()
            .atMost(Duration.ofSeconds(30))
            .untilAsserted(
                () -> {
                  assertThat(mongoTemplate.findById(id, ConsumerRecord.class).state())
                      .isEqualTo("executed");
                  assertThat(mongoTemplate.getDb().getCollection("scheduler_job").countDocuments())
                      .isGreaterThanOrEqualTo(1);
                });
        assertThat(handle.id()).isNotNull();
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void failedJobLogsFollowSaveSetting(boolean enabled) {
    try (var database = MongoDatabase.create()) {
      database.start();
      try (var context = application(database, "ratchet.logs.save-enabled=" + enabled)) {
        var jobs = context.getBean(MongoConsumerJobs.class);
        var queries = context.getBean(JobQueryService.class);
        var id =
            context
                .getBean(JobSchedulerService.class)
                .enqueue(jobs::logAndFail)
                .withMaxRetries(0)
                .submit()
                .id();
        await()
            .atMost(Duration.ofSeconds(30))
            .untilAsserted(
                () ->
                    assertThat(queries.getJobDetail(id).orElseThrow().summary().status())
                        .isEqualTo(JobStatus.FAILED));
        if (!enabled) {
          context.getBean(RatchetRuntime.class).close();
          assertThat(queries.getJobLogs(id, 10, 0).items()).isEmpty();
          assertThat(
                  context
                      .getBean(MongoTemplate.class)
                      .getDb()
                      .getCollection("scheduler_job_log")
                      .countDocuments())
              .isZero();
          return;
        }
        await()
            .atMost(Duration.ofSeconds(10))
            .untilAsserted(
                () ->
                    assertThat(queries.getJobLogs(id, 10, 0).items())
                        .singleElement()
                        .satisfies(line -> assertThat(line.message()).isEqualTo("before failure")));
      }
    }
  }

  @Test
  void validateOnlyStartsWithManuallyBootstrappedDatabase() throws Exception {
    try (var database = MongoDatabase.create();
        var script = MongoConsumerTest.class.getResourceAsStream("/ddl/mongodb-init.js")) {
      database.start();
      assertThat(script).isNotNull();
      var result =
          database.execInContainer(
              "mongosh",
              "--quiet",
              "ratchet_consumer",
              "--eval",
              new String(script.readAllBytes(), StandardCharsets.UTF_8));
      assertThat(result.getExitCode()).as(result.getStderr()).isZero();
      try (var context = application(database, "ratchet.schema.auto-migrate=false")) {
        MongoTemplate mongoTemplate = context.getBean(MongoTemplate.class);
        assertThat(mongoTemplate.getDb().listCollectionNames().into(new ArrayList<>()))
            .contains("scheduler_job");
        assertThat(
                mongoTemplate
                    .getDb()
                    .getCollection("scheduler_job")
                    .listIndexes()
                    .into(new ArrayList<>()))
            .isNotEmpty();
      }
    }
  }

  @Test
  void schemaAutoMigrateFalseRejectsMissingCollectionsWithoutMutatingTheDatabase() {
    try (MongoDBContainer database = MongoDatabase.create()) {
      database.start();
      assertThatThrownBy(() -> application(database, "ratchet.schema.auto-migrate=false"))
          .hasStackTraceContaining("missing collection scheduler_job");
      try (MongoClient client =
          MongoClients.create(database.getReplicaSetUrl("ratchet_consumer"))) {
        assertThat(
                client
                    .getDatabase("ratchet_consumer")
                    .listCollectionNames()
                    .into(new ArrayList<>()))
            .isEmpty();
      }
    }
  }

  private static ConfigurableApplicationContext application(
      MongoDBContainer database, String... additionalProperties) {
    Map<String, Object> properties =
        new LinkedHashMap<>(
            MongoConsumerProperties.connection(database.getReplicaSetUrl("ratchet_consumer")));
    for (String property : additionalProperties) {
      String[] keyValue = property.split("=", 2);
      properties.put(keyValue[0], keyValue[1]);
    }
    return new SpringApplicationBuilder(MongoConsumerApplication.class)
        .properties(properties)
        .run();
  }
}
