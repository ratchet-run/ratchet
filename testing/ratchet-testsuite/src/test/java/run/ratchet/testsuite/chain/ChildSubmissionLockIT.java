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
package run.ratchet.testsuite.chain;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import jakarta.enterprise.concurrent.ManagedExecutorService;
import jakarta.inject.Inject;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import javax.naming.InitialContext;
import org.jboss.arquillian.container.test.api.Deployment;
import org.jboss.shrinkwrap.api.spec.WebArchive;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobBuilder;
import run.ratchet.api.JobHandle;
import run.ratchet.api.JobResult;
import run.ratchet.api.JobSchedulerService;
import run.ratchet.api.JobStatus;
import run.ratchet.ri.core.DefaultJobCreationService;
import run.ratchet.ri.core.internal.ChainScheduler;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.spi.JobCrudStore;
import run.ratchet.testsuite.app.SimpleJob;
import run.ratchet.testsuite.app.TestRuntimeConfig;
import run.ratchet.testsuite.app.WorkflowBranchTracker;
import run.ratchet.testsuite.util.BaseRatchetIT;
import run.ratchet.testsuite.util.JobAssertions;
import run.ratchet.testsuite.util.RatchetArchiveBuilder;
import run.ratchet.testsuite.util.StoreCallGate;

class ChildSubmissionLockIT extends BaseRatchetIT {
  private static final Duration TIMEOUT = Duration.ofSeconds(30);

  @Inject private JobSchedulerService scheduler;
  @Inject private JobCrudStore store;

  @Deployment
  public static WebArchive createDeployment() {
    String dbType = System.getProperty("ratchet.test.db.type", "mysql");
    return RatchetArchiveBuilder.create()
        .addRatchetDependencies(System.getProperty("testsuite.profile", "wildfly-managed"), dbType)
        .addClasses(SimpleJob.class, WorkflowBranchTracker.class)
        .addStoreInfrastructure()
        .addStoreCallGate()
        .addBeansXml()
        .build();
  }

  @BeforeEach
  void resetJobs() {
    SimpleJob.resetCount();
    WorkflowBranchTracker.reset();
  }

  @AfterEach
  void resetGate() {
    StoreCallGate.reset(TIMEOUT);
  }

  @Test
  void laterPreferredBranchWinsEvenWhenPollerRunsDuringSubmit() throws Exception {
    JobBuilder builder =
        scheduler
            .enqueue(SimpleJob::execute)
            .<Void>when(JobResult::isSuccess, WorkflowBranchTracker::onFailure, 20)
            .<Void>when(JobResult::isSuccess, WorkflowBranchTracker::onSuccess, 10);
    JobHandle parent = submitAcrossPoll(builder, "persistWorkflowBranch");

    JobAssertions.assertJobCompleted(store, parent, TIMEOUT);
    await()
        .atMost(TIMEOUT)
        .untilAsserted(
            () -> {
              Map<String, JobStatus> statuses =
                  store.findDependants(parent.id(), 3, 0).stream()
                      .collect(Collectors.toMap(JobEntity::getMethodName, JobEntity::getStatus));
              assertEquals(
                  Map.of("onSuccess", JobStatus.SUCCEEDED, "onFailure", JobStatus.CANCELED),
                  statuses);
              assertTrue(WorkflowBranchTracker.successBranchFired());
              assertFalse(WorkflowBranchTracker.failureBranchFired());
            });
  }

  @Test
  void bothStepsRunEvenWhenPollerRunsDuringSubmit() throws Exception {
    JobBuilder builder =
        scheduler.enqueue(SimpleJob::execute).then(SimpleJob::execute).then(SimpleJob::execute);
    JobHandle parent = submitAcrossPoll(builder, "createChainSteps");

    JobAssertions.assertChainCompleted(store, parent, 3, TIMEOUT);
    assertEquals(3, SimpleJob.getInvocationCount());
  }

  private JobHandle submitAcrossPoll(JobBuilder builder, String caller) throws Exception {
    ManagedExecutorService executor =
        InitialContext.doLookup("java:comp/DefaultManagedExecutorService");
    // Each pause fires once. Arm both before submitting so the second create cannot slip past.
    StoreCallGate.Pause first =
        StoreCallGate.pauseNext("create", DefaultJobCreationService.class, caller);
    StoreCallGate.Pause second =
        StoreCallGate.pauseNext("create", DefaultJobCreationService.class, caller);
    Future<JobHandle> submission = executor.submit(builder::submit);
    JobEntity visible = null;
    try {
      first.awaitParked(TIMEOUT);
      first.release();
      second.awaitParked(TIMEOUT);
      JobHandle probe = scheduler.enqueue(WorkflowBranchTracker::onConditional).submit();
      JobAssertions.assertJobCompleted(store, probe, TIMEOUT);
      // SQL hides the uncommitted parent. MongoDB exposes it even during the first create.
      if ("mongodb".equals(TestRuntimeConfig.dbType())) {
        visible = store.findByIdLatest(first.jobId()).orElseThrow();
      }
    } finally {
      first.release();
      second.release();
    }
    JobHandle parent = submission.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
    assertEquals(parent.id(), first.jobId());
    if (visible != null) {
      assertEquals(JobStatus.PENDING, visible.getStatus());
      assertEquals(ChainScheduler.CHAIN_LOCK_TIME, visible.getScheduledTime());
    }
    return parent;
  }
}
