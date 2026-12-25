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
package run.ratchet.testsuite.transaction;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import jakarta.inject.Inject;
import jakarta.transaction.UserTransaction;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.jboss.arquillian.container.test.api.Deployment;
import org.jboss.shrinkwrap.api.spec.WebArchive;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobStatus;
import run.ratchet.ri.core.internal.PostExecutionHandler;
import run.ratchet.ri.payload.JobPayloadFactory;
import run.ratchet.store.entity.BatchEntity;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.spi.BatchStore;
import run.ratchet.store.spi.JobCrudStore;
import run.ratchet.testsuite.app.TestTransactionRunner;
import run.ratchet.testsuite.util.BaseRatchetIT;
import run.ratchet.testsuite.util.RatchetArchiveBuilder;

/**
 * Exercises the completion transaction opened by {@link PostExecutionHandler}: the batch-child
 * completion ack commits in its own transaction and survives a rollback of the caller's JTA
 * context. The annotation is pinned by reflection in the store TCK, but only a live container
 * proves that the container actually suspends the caller transaction rather than silently treating
 * the attribute as REQUIRED and re-executing completed work.
 *
 * <p>JPA-only: exercises JTA suspension semantics not applicable to document stores.
 */
@EnabledIfSystemProperty(named = "ratchet.test.db.type", matches = "mysql|postgresql")
class PostExecutionRequiresNewIT extends BaseRatchetIT {

  @Inject private PostExecutionHandler postExecutionHandler;

  @Inject private BatchStore batchStore;

  @Inject private JobCrudStore jobCrudStore;

  @Inject private UserTransaction utx;

  @Inject private TestTransactionRunner txRunner;

  @Deployment
  public static WebArchive createDeployment() {
    String dbType = System.getProperty("ratchet.test.db.type", "mysql");
    String profile = System.getProperty("testsuite.profile", "wildfly-managed");

    return RatchetArchiveBuilder.create()
        .addRatchetDependencies(profile, dbType)
        .addStoreInfrastructure()
        .addBeansXml()
        .build();
  }

  @Test
  void batchChildAck_commitsInOwnTransaction_andSurvivesCallerRollback() throws Exception {
    // A three-item batch so neither the ack nor the probe below completes it: the only observable
    // effect is the completed-child counter moving, with no completion cascade.
    JobEntity child =
        txRunner.call(
            () -> {
              JobEntity parent = jobCrudStore.save(batchParentJob());
              BatchEntity batch = new BatchEntity();
              batch.setId(parent.getId());
              batch.setTotalItems(3);
              batchStore.saveBatch(batch);

              JobEntity runningChild = batchParentJob();
              runningChild.setJobType(JobExecutionType.BATCH_CHILD);
              runningChild.setDependsOn(parent.getId());
              runningChild.setStatus(JobStatus.RUNNING);
              return jobCrudStore.save(runningChild);
            });

    utx.begin();
    try {
      Instant now = Instant.now();
      assertTrue(postExecutionHandler.completeSuccess(child, null, null, now, now, 0, 0L, null));
    } finally {
      utx.rollback();
    }

    // Read the committed counter without going through the JPA first/second-level cache: a fresh
    // atomic increment locks and reads the live row, then returns the post-update value. If the
    // REQUIRES_NEW ack committed, the row is already 1 and this returns 2; if the ack had instead
    // joined and rolled back with the caller, the row would be 0 and this would return 1.
    int afterProbeIncrement =
        batchStore.incrementCompletedAtomic(child.getDependsOn(), 0L).completedItems();
    assertEquals(
        2,
        afterProbeIncrement,
        "REQUIRES_NEW ack must commit independently of the rolled-back caller transaction");
  }

  private static JobEntity batchParentJob() {
    JobEntity job = new JobEntity();
    job.setJobType(JobExecutionType.BATCH_PARENT);
    job.setStatus(JobStatus.PENDING);
    job.setPriority(JobPriority.NORMAL);
    job.setBackoffPolicy(BackoffPolicy.NONE);
    // Future-dated so the running poller never claims the parent anchor mid-test.
    job.setScheduledTime(Instant.now().plus(Duration.ofHours(1)));
    job.setPayload(JobPayloadFactory.noop());
    job.setIdempotencyKey(UUID.randomUUID().toString());
    return job;
  }
}
