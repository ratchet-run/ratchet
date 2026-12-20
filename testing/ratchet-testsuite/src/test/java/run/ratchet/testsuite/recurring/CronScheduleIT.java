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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import jakarta.inject.Inject;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Set;
import org.jboss.arquillian.container.test.api.Deployment;
import org.jboss.shrinkwrap.api.spec.WebArchive;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobFilter;
import run.ratchet.api.JobHandle;
import run.ratchet.ri.core.internal.RecurringAnnotationMaintenanceService;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.testsuite.app.CronTestJobs;
import run.ratchet.testsuite.app.TestJobService;
import run.ratchet.testsuite.util.BaseRatchetIT;
import run.ratchet.testsuite.util.RatchetArchiveBuilder;

/** Validates programmatic recurring job scheduling via cron expression. */
class CronScheduleIT extends BaseRatchetIT {

  @Inject private TestJobService jobService;

  @Inject private RecurringJobStore recurringJobStore;

  @Inject private RecurringAnnotationMaintenanceService annotationMaintenance;

  @Deployment
  public static WebArchive createDeployment() {
    String dbType = System.getProperty("ratchet.test.db.type", "mysql");
    String profile = System.getProperty("testsuite.profile", "wildfly-managed");

    return RatchetArchiveBuilder.create()
        .addRatchetDependencies(profile, dbType)
        .addClasses(CronTestJobs.class, TestJobService.class)
        .addStoreInfrastructure()
        .addBeansXml()
        .build();
  }

  @BeforeEach
  void resetTrackers() {
    CronTestJobs.reset();
  }

  @Test
  void scheduleRecurring_shouldFireAtCronRate() {
    Instant submitted = Instant.now();
    // Fire every second (Quartz cron format: sec min hour day month day-of-week)
    JobHandle handle =
        jobService.scheduleRecurring("*/1 * * * * ?", ZoneOffset.UTC, CronTestJobs::tick).submit();

    // Wait up to 8 seconds for at least 2 ticks
    await()
        .atMost(Duration.ofSeconds(8))
        .pollInterval(Duration.ofMillis(200))
        .untilAsserted(
            () ->
                assertTrue(
                    CronTestJobs.tickCount() >= 2,
                    "Expected at least 2 ticks but got " + CronTestJobs.tickCount()));

    var def = recurringJobStore.getRecurring(handle.id()).orElseThrow();
    assertEquals(handle.id(), def.id());
    assertNotNull(def.nextFire());
    // The next fire can already be due here, because the poller runs at most once a second.
    assertTrue(
        def.nextFire().isAfter(submitted.plusSeconds(2)),
        "Two ticks should move the next fire by two seconds but it was " + def.nextFire());
  }

  @Test
  void scheduleRecurring_withInvalidCron_shouldThrow() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            jobService
                .scheduleRecurring("not a cron", ZoneOffset.UTC, CronTestJobs::tick)
                .submit());
  }

  @Test
  void scheduleRecurring_withNullTask_shouldThrow() {
    assertThrows(
        NullPointerException.class,
        () -> jobService.scheduleRecurring("0 * * * * ?", ZoneOffset.UTC, null).submit());
  }

  @Test
  void scheduleRecurring_withHourlyCron_shouldSubmit() {
    JobHandle handle =
        jobService.scheduleRecurring("0 0 * * * ?", ZoneOffset.UTC, CronTestJobs::tick).submit();

    assertNotNull(handle.id());
  }

  @Test
  void scheduleRecurring_withDailyCronAndNamedZone_shouldSubmit() {
    ZoneId zone = ZoneId.of("America/New_York");
    JobHandle handle =
        jobService.scheduleRecurring("0 0 0 * * ?", zone, CronTestJobs::tick).submit();

    assertNotNull(handle.id());
  }

  @Test
  void scheduleRecurring_withChangedTags_shouldReplaceTheStoredTags() {
    JobHandle first = submitTagged("gpu");

    assertEquals(first.id(), submitTagged("cpu").id());

    assertEquals(0, countTagged("gpu"));
    assertEquals(1, countTagged("cpu"));
  }

  @Test
  void scheduleTakenOverFromAnAnnotation_shouldSurviveTheStartupCleanup() {
    JobHandle handle = submitTagged("reports");
    recurringJobStore.replaceRecurringTags(
        recurringJobStore.getRecurring(handle.id()).orElseThrow(),
        List.of(RecurringJobStore.ANNOTATION_TAG));

    submitTagged("reports");

    assertEquals(
        0,
        annotationMaintenance.cancelOrphanedRecurringAnnotationJobs(
            Set.of(), Instant.now().plusSeconds(60)));
    assertTrue(recurringJobStore.getRecurring(handle.id()).isPresent());
  }

  private JobHandle submitTagged(String tag) {
    return jobService
        .scheduleRecurring("0 0 0 1 1 ?", ZoneOffset.UTC, CronTestJobs::tick)
        .withBusinessKey("changed-tags")
        .withTags(List.of(tag))
        .submit();
  }

  private long countTagged(String tag) {
    return recurringJobStore.countRecurring(JobFilter.builder().tags(tag).build());
  }
}
