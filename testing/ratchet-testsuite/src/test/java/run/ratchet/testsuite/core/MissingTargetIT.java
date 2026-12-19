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
package run.ratchet.testsuite.core;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import jakarta.inject.Inject;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.jboss.arquillian.container.test.api.Deployment;
import org.jboss.shrinkwrap.api.spec.WebArchive;
import org.junit.jupiter.api.Test;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobSchedulerService;
import run.ratchet.api.JobStatus;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.spi.JobAuditStore;
import run.ratchet.store.spi.JobStore;
import run.ratchet.testsuite.app.SimpleJob;
import run.ratchet.testsuite.util.BaseRatchetIT;
import run.ratchet.testsuite.util.RatchetArchiveBuilder;

/** A job whose class this deployment does not have waits for a node that has it, up to a limit. */
class MissingTargetIT extends BaseRatchetIT {
  private static final String ADDED_LATER = "run.ratchet.testsuite.app.AddedInTheNextVersion";

  @Inject private JobStore store;
  @Inject private JobSchedulerService scheduler;

  @Deployment
  public static WebArchive createDeployment() {
    String dbType = System.getProperty("ratchet.test.db.type", "mysql");
    return RatchetArchiveBuilder.create()
        .addRatchetDependencies(System.getProperty("testsuite.profile", "wildfly-managed"), dbType)
        .addClasses(SimpleJob.class)
        .addStoreInfrastructure()
        .addResource(
            RatchetArchiveBuilder.testRuntimeConfigContent(
                dbType, Map.of("ratchet.execution.missing-target-grace-seconds", "5")),
            "ratchet-testsuite.properties")
        .addBeansXml()
        .build();
  }

  @Test
  void jobWaitsForItsCallbackClassThenRuns() {
    SimpleJob.resetCount();
    UUID id = persist(SimpleJob.class.getName(), call(ADDED_LATER));

    JobEntity waiting = awaitHandedBack(id);

    assertEquals(0, waiting.getAttempts());
    assertEquals(0, SimpleJob.getInvocationCount());
    assertTrue(
        store
            .capability(JobAuditStore.class)
            .orElseThrow()
            .findExecutionsByJobId(id, 10, 0)
            .isEmpty());
    // The job now names only classes this deployment has, as it would on a node with the new
    // version.
    waiting.setOnSuccessPayload(null);
    waiting.setScheduledTime(Instant.now().minusSeconds(1));
    store.save(waiting);
    awaitStatus(id, JobStatus.SUCCEEDED);
    assertEquals(1, SimpleJob.getInvocationCount());
  }

  @Test
  void jobFailsAfterTheLimitAndAManualRetryWaitsAgain() {
    UUID id = persist(ADDED_LATER, null);
    JobEntity waiting = awaitHandedBack(id);
    Instant first = waiting.getTargetMissingSince();
    waiting.setScheduledTime(first.plusSeconds(6));
    store.save(waiting);

    JobEntity failed = awaitStatus(id, JobStatus.FAILED);
    // The server's class loader adds its own text after this.
    String reason = "java.lang.SecurityException: Class " + ADDED_LATER + " cannot be loaded: ";
    assertTrue(failed.getLastError().startsWith(reason), failed.getLastError());
    assertNull(failed.getQueueWaitMs(), "the body never started");

    assertTrue(scheduler.retryJob(id));
    assertTrue(awaitHandedBack(id).getTargetMissingSince().isAfter(first));
  }

  private JobEntity awaitHandedBack(UUID id) {
    await()
        .atMost(Duration.ofSeconds(30))
        .untilAsserted(
            () -> {
              JobEntity job = store.findById(id).orElseThrow();
              assertEquals(JobStatus.PENDING, job.getStatus());
              assertTrue(job.getTargetMissingSince() != null, "not handed back yet");
              assertNull(job.getPickedBy());
            });
    return store.findById(id).orElseThrow();
  }

  private JobEntity awaitStatus(UUID id, JobStatus status) {
    await()
        .atMost(Duration.ofSeconds(60))
        .untilAsserted(() -> assertEquals(status, store.findById(id).orElseThrow().getStatus()));
    return store.findById(id).orElseThrow();
  }

  private static JobPayload call(String target) {
    return new JobPayload(target, "execute", "()V", true, List.of(), null);
  }

  private UUID persist(String target, JobPayload onSuccess) {
    JobEntity job = new JobEntity();
    job.setJobType(JobExecutionType.SINGLE);
    job.setStatus(JobStatus.PENDING);
    job.setPriority(JobPriority.NORMAL);
    job.setScheduledTime(Instant.now().minusSeconds(1));
    job.setPayload(call(target));
    job.setOnSuccessPayload(onSuccess);
    job.setIdempotencyKey(UUID.randomUUID().toString());
    job.setBackoffPolicy(BackoffPolicy.NONE);
    job.setAttempts(0);
    job.setMaxRetries(0);
    return store.save(job).getId();
  }
}
