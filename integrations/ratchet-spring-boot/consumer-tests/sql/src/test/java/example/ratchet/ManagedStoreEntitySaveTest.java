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
package example.ratchet;

import static org.assertj.core.api.Assertions.assertThat;

import jakarta.persistence.EntityManager;
import jakarta.persistence.EntityManagerFactory;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.orm.jpa.EntityManagerFactoryUtils;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobStatus;
import run.ratchet.consumer.sql.SqlDatabase;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionEntity;
import run.ratchet.store.entity.JobExecutionEntity.ExecutionStatus;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.spi.JobAuditStore;
import run.ratchet.store.spi.JobStore;

class ManagedStoreEntitySaveTest {
  private static SqlDatabase database;

  private ConfigurableApplicationContext context;
  private JobStore store;
  private TransactionTemplate transactions;
  private UUID jobId;

  @BeforeAll
  static void startDatabase() {
    database = SqlDatabase.start();
  }

  @AfterAll
  static void stopDatabase() {
    if (database != null) database.close();
  }

  @BeforeEach
  void startApplication() {
    context =
        new SpringApplicationBuilder(ConsumerApplication.class)
            .properties(database.properties())
            .run();
    store = context.getBean(JobStore.class);
    transactions = new TransactionTemplate(context.getBean(PlatformTransactionManager.class));

    var pending = new JobEntity();
    pending.setStatus(JobStatus.PENDING);
    pending.setScheduledTime(Instant.now().plus(1, ChronoUnit.DAYS));
    pending.setJobType(JobExecutionType.SINGLE);
    pending.setIdempotencyKey(UUID.randomUUID().toString());
    pending.setPriority(JobPriority.NORMAL);
    pending.setBackoffPolicy(BackoffPolicy.NONE);
    pending.setPayload(
        new JobPayload("test.StoreBoundary", "check", "()V", false, List.of(), null));
    jobId = store.create(pending).getId();
  }

  @AfterEach
  void stopApplication() {
    if (context != null) context.close();
  }

  @Test
  void legacyExecutionSavedFromASeparateCopyUpdatesTheLoadedInstance() {
    var audit = store.capability(JobAuditStore.class).orElseThrow();
    var original = audit.saveExecution(JobExecutionEntity.start(jobId, 1, "node"));
    transactions.executeWithoutResult(
        status -> {
          var managed = audit.findLatestExecution(jobId).orElseThrow();
          assertThat(managed.getStatus()).isEqualTo(ExecutionStatus.RUNNING);
          var copy = JobExecutionEntity.start(jobId, 1, "node");
          copy.setId(original.getId());
          copy.setStartedAt(original.getStartedAt());
          copy.markSucceeded(original.getStartedAt().plusMillis(100));
          assertThat(audit.saveExecution(copy)).isSameAs(managed);

          var found = audit.findLatestExecution(jobId).orElseThrow();
          assertThat(found.getStatus()).isEqualTo(ExecutionStatus.SUCCEEDED);
          assertThat(managed.getStatus()).isEqualTo(ExecutionStatus.SUCCEEDED);
          managed.setNodeId("other-node");
          flush();
        });
    var saved = audit.findLatestExecution(jobId).orElseThrow();
    assertThat(saved.getStatus()).isEqualTo(ExecutionStatus.SUCCEEDED);
    assertThat(saved.getNodeId()).isEqualTo("other-node");
  }

  @Test
  void legacyExecutionSavedFromTheLoadedInstanceStaysManaged() {
    var audit = store.capability(JobAuditStore.class).orElseThrow();
    var start = JobExecutionEntity.start(jobId, 1, "node");
    start.setStartedAt(start.getStartedAt().truncatedTo(ChronoUnit.MILLIS));
    var original = audit.saveExecution(start);
    var endedAt = original.getStartedAt().plusMillis(100);
    transactions.executeWithoutResult(
        status -> {
          var managed = audit.findLatestExecution(jobId).orElseThrow();
          managed.markSucceeded(endedAt);
          assertThat(audit.saveExecution(managed)).isSameAs(managed);

          assertThat(entityManager().contains(managed)).isTrue();
          assertThat(audit.findLatestExecution(jobId).orElseThrow().getStatus())
              .isEqualTo(ExecutionStatus.SUCCEEDED);
          managed.setNodeId("other-node");
          flush();
        });
    var saved = audit.findLatestExecution(jobId).orElseThrow();
    assertThat(saved.getStatus()).isEqualTo(ExecutionStatus.SUCCEEDED);
    assertThat(saved.getNodeId()).isEqualTo("other-node");
    assertThat(saved.getEndedAt().toEpochMilli()).isEqualTo(endedAt.toEpochMilli());
    assertThat(saved.getDurationMs()).isEqualTo(100L);
  }

  @Test
  void applicationEntityStaysManagedAfterBatchSubmit() {
    var id = "batch-owner-" + UUID.randomUUID();
    var service = context.getBean(ConsumerService.class);
    transactions.executeWithoutResult(
        status -> entityManager().persist(new ConsumerRecord(id, "new")));
    transactions.executeWithoutResult(
        status -> {
          var owner = entityManager().find(ConsumerRecord.class, id);
          service.submitBatch(id + "-a", id + "-b");
          owner.setState("batch submitted");
        });
    transactions.executeWithoutResult(
        status ->
            assertThat(entityManager().find(ConsumerRecord.class, id).getState())
                .isEqualTo("batch submitted"));
  }

  private void flush() {
    entityManager().flush();
  }

  private EntityManager entityManager() {
    var factory = context.getBean(EntityManagerFactory.class);
    var em = EntityManagerFactoryUtils.getTransactionalEntityManager(factory);
    assertThat(em).isNotNull();
    return em;
  }
}
