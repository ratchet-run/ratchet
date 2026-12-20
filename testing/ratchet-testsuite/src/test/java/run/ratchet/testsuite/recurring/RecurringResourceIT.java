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
package run.ratchet.testsuite.recurring;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import jakarta.inject.Inject;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import org.jboss.arquillian.container.test.api.Deployment;
import org.jboss.shrinkwrap.api.spec.WebArchive;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobFilter;
import run.ratchet.api.JobQueryService;
import run.ratchet.api.JobSchedulerService;
import run.ratchet.api.JobStatus;
import run.ratchet.api.JobSummary;
import run.ratchet.api.RecurringJobBuilder;
import run.ratchet.api.RecurringOverlapPolicy;
import run.ratchet.api.ResourceLimit;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.testsuite.app.ResourceTestJob;
import run.ratchet.testsuite.app.TestJobService;
import run.ratchet.testsuite.util.BaseRatchetIT;
import run.ratchet.testsuite.util.RatchetArchiveBuilder;

/** Runs of one schedule overlap, unless a resource makes them wait or the schedule skips them. */
class RecurringResourceIT extends BaseRatchetIT {

  private static final String RESOURCE = "recurring-res";

  @Inject private TestJobService jobService;

  @Inject private RecurringJobStore recurringJobStore;

  @Inject private JobSchedulerService scheduler;

  @Inject private JobQueryService queryService;

  @Deployment
  public static WebArchive createDeployment() {
    String dbType = System.getProperty("ratchet.test.db.type", "mysql");
    String profile = System.getProperty("testsuite.profile", "wildfly-managed");

    return RatchetArchiveBuilder.create()
        .addRatchetDependencies(profile, dbType)
        .addClasses(ResourceTestJob.class, TestJobService.class)
        .addStoreInfrastructure()
        .addBeansXml()
        .build();
  }

  @BeforeEach
  void resetState() {
    ResourceTestJob.reset();
  }

  @Test
  void runsOfOneSchedule_shouldOverlapWithoutAResource() {
    ResourceTestJob.closeGate();
    UUID schedule = slowSchedule().submit().id();
    try {
      awaitAtMostThirtySeconds(() -> ResourceTestJob.getGatedRunning() >= 2);
    } finally {
      stopAndDrain(schedule);
    }
    assertTrue(ResourceTestJob.getMaxConcurrentSeen() >= 2, "runs overlap by default");
  }

  @Test
  void runsOfOneSchedule_shouldWaitForEachOtherWithALimitOfOne() {
    scheduler.setResourceLimit(
        ResourceLimit.of(RESOURCE, 1).withRetryDelay(Duration.ofMillis(200)));
    ResourceTestJob.closeGate();
    UUID schedule = slowSchedule().withResource(RESOURCE).submit().id();
    try {
      awaitAtMostThirtySeconds(() -> ResourceTestJob.getGatedRunning() == 1 && waitingRuns() >= 2);
    } finally {
      stopAndDrain(schedule);
    }
    assertTrue(ResourceTestJob.getCompletedCount() >= 3, "waiting runs start after the first");
    assertEquals(1, ResourceTestJob.getMaxConcurrentSeen(), "runs of the schedule overlapped");
  }

  @Test
  void runsOfOneSchedule_shouldBeSkippedWhileOneIsActive() {
    ResourceTestJob.closeGate();
    UUID schedule = slowSchedule().withOverlapPolicy(RecurringOverlapPolicy.SKIP).submit().id();
    try {
      awaitAtMostThirtySeconds(() -> ResourceTestJob.getGatedRunning() == 1);
      Instant later = nextFire(schedule).plusSeconds(3);
      awaitAtMostThirtySeconds(() -> nextFire(schedule).isAfter(later));
      assertEquals(1, runs(JobStatus.PENDING, JobStatus.RUNNING).size());
      assertEquals(0, ResourceTestJob.getCompletedCount());

      ResourceTestJob.openGate();
      awaitAtMostThirtySeconds(() -> ResourceTestJob.getCompletedCount() >= 2);
    } finally {
      stopAndDrain(schedule);
    }
    assertEquals(1, ResourceTestJob.getMaxConcurrentSeen(), "runs of the schedule overlapped");
  }

  /**
   * Fires every second. Each run stays in its body until the gate opens. The schedule has no
   * business key, because one that no annotation declares does not fire during the start-up grace.
   */
  private RecurringJobBuilder slowSchedule() {
    return jobService.scheduleRecurring(
        "*/1 * * * * ?", ZoneOffset.UTC, ResourceTestJob::ignoreInterruptUntilReleased);
  }

  private Instant nextFire(UUID schedule) {
    return recurringJobStore.getRecurring(schedule).orElseThrow().nextFire();
  }

  private long waitingRuns() {
    return runs(JobStatus.PENDING).stream()
        .filter(run -> ("Waiting for resource: " + RESOURCE).equals(run.lastError()))
        .count();
  }

  private List<JobSummary> runs(JobStatus... statuses) {
    return queryService.findJobs(JobFilter.builder().statuses(statuses).build(), 100, 0).items();
  }

  private void stopAndDrain(UUID schedule) {
    scheduler.cancelJob(schedule);
    ResourceTestJob.openGate();
    awaitAtMostThirtySeconds(() -> runs(JobStatus.PENDING, JobStatus.RUNNING).isEmpty());
  }

  private static void awaitAtMostThirtySeconds(Callable<Boolean> condition) {
    await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(100)).until(condition);
  }
}
