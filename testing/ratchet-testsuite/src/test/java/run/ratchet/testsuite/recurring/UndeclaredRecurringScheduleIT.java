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
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.jboss.arquillian.container.test.api.Deployment;
import org.jboss.shrinkwrap.api.spec.WebArchive;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import run.ratchet.ri.core.RecurringScheduler;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.testsuite.app.CronTestJobs;
import run.ratchet.testsuite.app.TestCleanupStrategy;
import run.ratchet.testsuite.app.TestJobService;
import run.ratchet.testsuite.app.TestRecurringJobs;
import run.ratchet.testsuite.util.BaseRatchetIT;
import run.ratchet.testsuite.util.RatchetArchiveBuilder;

/** A node next to schedules of another application version on the same store. */
class UndeclaredRecurringScheduleIT extends BaseRatchetIT {

  @Inject private TestJobService jobService;

  @Inject private RecurringJobStore recurringJobStore;

  @Inject private RecurringScheduler recurringScheduler;

  @Inject private TestCleanupStrategy cleanupStrategy;

  @Deployment
  public static WebArchive createDeployment() {
    String dbType = System.getProperty("ratchet.test.db.type", "mysql");
    String profile = System.getProperty("testsuite.profile", "wildfly-managed");

    return RatchetArchiveBuilder.create()
        .addRatchetDependencies(profile, dbType)
        .addClasses(TestRecurringJobs.class, CronTestJobs.class, TestJobService.class)
        .addStoreInfrastructure()
        .addBeansXml()
        .build();
  }

  @BeforeEach
  void resetCounts() {
    TestRecurringJobs.resetCounts();
    CronTestJobs.reset();
  }

  @AfterEach
  void stopRecurringScheduler() {
    recurringScheduler.stop();
  }

  @Test
  void onlyAnnotationsThatTheApplicationDeclaresFire() {
    Instant overdue = Instant.now().minusSeconds(60).truncatedTo(ChronoUnit.MILLIS);
    UUID otherVersion = yearlySchedule("other-version");
    recurringJobStore.replaceRecurringTags(
        recurringJobStore.getRecurring(otherVersion).orElseThrow(),
        List.of(RecurringJobStore.ANNOTATION_TAG));
    recurringJobStore.advanceNextFire(otherVersion, overdue);

    await()
        .atMost(Duration.ofSeconds(30))
        .untilAsserted(() -> assertTrue(TestRecurringJobs.getEveryFiveSecondsCount() >= 2));
    assertEquals(0, CronTestJobs.tickCount());
    assertEquals(overdue, recurringJobStore.getRecurring(otherVersion).orElseThrow().nextFire());
    assertEquals(
        Set.of("other-version", TestRecurringJobs.EVERY_FIVE_SECONDS_JOB_ID),
        recurringJobStore.findRecurringAnnotationKeys());

    recurringJobStore.advanceNextFire(yearlySchedule("created-in-code"), overdue);

    await()
        .atMost(Duration.ofSeconds(30))
        .untilAsserted(() -> assertEquals(1, CronTestJobs.tickCount()));
  }

  private UUID yearlySchedule(String businessKey) {
    return jobService
        .scheduleRecurring("0 0 0 1 1 ?", ZoneOffset.UTC, CronTestJobs::tick)
        .withBusinessKey(businessKey)
        .submit()
        .id();
  }

  @Override
  @BeforeEach
  protected void truncateAll() {
    // The @Recurring master is registered during CDI startup, so keep the recurring jobs.
    // Clear only this singleton lease so residue from a previous deployment cannot block polling.
    cleanupStrategy.deleteSchedulerLock("recurringScheduler");
  }
}
