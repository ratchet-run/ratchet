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
package run.ratchet.quarkus.it;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import jakarta.persistence.EntityManagerFactory;
import jakarta.transaction.UserTransaction;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobStatus;
import run.ratchet.quarkus.it.tck.QuarkusRatchetTckProfile;
import run.ratchet.store.entity.BatchEntity;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.spi.BatchStore;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.spi.RatchetEntityManagerProvider;

@QuarkusTest
@QuarkusTestResource(RatchetDatabaseTestResource.class)
@TestProfile(QuarkusRatchetTckProfile.class)
@DisabledIfSystemProperty(named = "quarkus.datasource.db-kind", matches = "(?!postgresql$).*")
class PostgresqlReturningMutationTest {
  @Inject JobStore jobs;
  @Inject Instance<RatchetEntityManagerProvider> entityManagers;
  @Inject UserTransaction transaction;

  @Test
  void flushesBatchChangesBeforeReturningAndRollsBackMutation() throws Exception {
    var batches = jobs.capability(BatchStore.class).orElseThrow();
    var id = jobs.create(futureJob()).getId();
    try {
      var batch = new BatchEntity();
      batch.setId(id);
      batch.setTotalItems(10);
      batches.saveBatch(batch);

      var em = entityManagers.get().getEntityManager();
      var factory = em.getEntityManagerFactory();
      assertEquals(
          "true", String.valueOf(factory.getProperties().get("hibernate.cache.use_query_cache")));
      assertEquals(0, cachedCompletedItems(factory, id));

      transaction.begin();
      try {
        var managed = em.find(BatchEntity.class, id);
        managed.setCompletedItems(2);
        assertEquals(2, batches.findBatchById(id).orElseThrow().getCompletedItems());

        managed.setCompletedItems(3);
        assertEquals(4, batches.incrementCompletedAtomic(id, 0L).completedItems());
        assertEquals(4, batches.findBatchById(id).orElseThrow().getCompletedItems());
      } finally {
        transaction.rollback();
      }

      assertEquals(0, batches.findBatchById(id).orElseThrow().getCompletedItems());
      assertEquals(0, cachedCompletedItems(factory, id));
      assertEquals(1, batches.incrementCompletedAtomic(id, 0L).completedItems());
      assertEquals(1, cachedCompletedItems(factory, id));
    } finally {
      jobs.delete(id);
    }
  }

  private static int cachedCompletedItems(EntityManagerFactory factory, UUID id) {
    try (var reader = factory.createEntityManager()) {
      return reader
          .createQuery(
              "select batch.completedItems from BatchEntity batch where batch.id = :id",
              Integer.class)
          .setParameter("id", id)
          .setHint("org.hibernate.cacheable", true)
          .getSingleResult();
    }
  }

  private static JobEntity futureJob() {
    var job = new JobEntity();
    job.setStatus(JobStatus.PENDING);
    job.setScheduledTime(Instant.now().plus(1, ChronoUnit.DAYS));
    job.setJobType(JobExecutionType.SINGLE);
    job.setIdempotencyKey(UUID.randomUUID().toString());
    job.setPriority(JobPriority.NORMAL);
    job.setBackoffPolicy(BackoffPolicy.NONE);
    job.setPayload(
        new JobPayload(
            PostgresqlReturningMutationTest.class.getName(),
            "unused",
            "()V",
            false,
            List.of(),
            null));
    return job;
  }
}
