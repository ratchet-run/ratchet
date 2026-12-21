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
package run.ratchet.testsuite.archiving;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.cronutils.model.CronType;
import com.cronutils.model.definition.CronDefinitionBuilder;
import com.cronutils.parser.CronParser;
import jakarta.inject.Inject;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.stream.IntStream;
import org.jboss.arquillian.container.test.api.Deployment;
import org.jboss.shrinkwrap.api.spec.WebArchive;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobStatus;
import run.ratchet.ri.core.JobArchivingService;
import run.ratchet.ri.payload.JobPayloadFactory;
import run.ratchet.spi.ExecutorProvider;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.spi.ArchiveStore;
import run.ratchet.store.spi.JobCrudStore;
import run.ratchet.store.spi.JobStore;
import run.ratchet.testsuite.app.SimpleJob;
import run.ratchet.testsuite.app.TestDataManipulator;
import run.ratchet.testsuite.app.TestJobService;
import run.ratchet.testsuite.util.BaseRatchetIT;
import run.ratchet.testsuite.util.RatchetArchiveBuilder;

@EnabledIfSystemProperty(
    named = "ratchet.test.db.type",
    matches = "mysql|postgresql|oracle|sqlserver")
class ScheduledJobArchivingIT extends BaseRatchetIT {
  private static final CronParser CRON_PARSER =
      new CronParser(CronDefinitionBuilder.instanceDefinitionFor(CronType.QUARTZ));
  private static final int REJECTED_TIMEOUT = 4242;

  @Inject private ExecutorProvider executorProvider;
  @Inject private JobStore jobStore;
  @Inject private JobCrudStore jobCrudStore;
  @Inject private ArchiveStore archiveStore;
  @Inject private JobArchivingService archivingService;
  @Inject private TestDataManipulator dataManipulator;

  @Deployment
  public static WebArchive createDeployment() {
    String dbType = System.getProperty("ratchet.test.db.type", "mysql");
    String profile = System.getProperty("testsuite.profile", "wildfly-managed");

    return RatchetArchiveBuilder.create()
        .addRatchetDependencies(profile, dbType)
        .addClasses(SimpleJob.class, TestJobService.class)
        .addStoreInfrastructure()
        .addBeansXml()
        .build();
  }

  @Test
  void scheduledPassCommitsHealthyMovesAndPurgeDespiteARejectedJob() {
    var stale = persistFailedJob(0).getId();
    archiveStore.archiveAndDeleteJobsBatch(List.of(stale), "stale", "it");
    var row = archiveStore.findArchivedJob(stale).orElseThrow();
    dataManipulator.setArchivedAt(row.getId(), Instant.now().minus(4, ChronoUnit.DAYS));
    var healthy = persistFailedJob(0).getId();
    // Together these tags are longer than 4,000 bytes, where SQL types and binds have limits.
    var tags = IntStream.range(0, 100).mapToObj(i -> "é".repeat(60) + "-" + i).toList();
    jobStore.insertTags(healthy, tags);
    var rejected = persistFailedJob(REJECTED_TIMEOUT).getId();
    dataManipulator.setJobUpdatedAt(healthy, Instant.now().minus(3, ChronoUnit.DAYS));
    dataManipulator.setJobUpdatedAt(rejected, Instant.now().minus(2, ChronoUnit.DAYS));
    var scheduler = executorProvider.getScheduledExecutor();
    var cron = CRON_PARSER.parse("0/2 * * * * ?");
    dataManipulator.rejectArchivedTimeout(REJECTED_TIMEOUT);
    try {
      archivingService.init(scheduler, true, 1, 2, cron);
      await()
          .atMost(Duration.ofSeconds(30))
          .untilAsserted(
              () -> {
                var archived = archiveStore.findArchivedJob(healthy);
                assertTrue(archived.isPresent());
                assertEquals(Set.copyOf(tags), Set.of(archived.get().getTags().split(",")));
                assertTrue(jobCrudStore.findById(healthy).isEmpty());
                assertTrue(archiveStore.findArchivedJob(stale).isEmpty());
                assertTrue(jobCrudStore.findById(rejected).isPresent());
                assertTrue(archiveStore.findArchivedJob(rejected).isEmpty());
              });
    } finally {
      archivingService.init(scheduler, false, 1, 2, cron);
      // Oracle refuses this while the last pass still has an open transaction.
      await()
          .atMost(Duration.ofSeconds(30))
          .ignoreExceptions()
          .until(
              () -> {
                dataManipulator.acceptAllArchivedTimeouts();
                return true;
              });
    }
  }

  private JobEntity persistFailedJob(int timeoutSec) {
    JobEntity job = new JobEntity();
    job.setJobType(JobExecutionType.SINGLE);
    job.setStatus(JobStatus.FAILED);
    job.setPriority(JobPriority.NORMAL);
    job.setScheduledTime(Instant.now().minusSeconds(5));
    job.setPayload(JobPayloadFactory.noop());
    job.setIdempotencyKey(UUID.randomUUID().toString());
    job.setBackoffPolicy(BackoffPolicy.NONE);
    job.setAttempts(0);
    job.setMaxRetries(0);
    job.setLastError("boom");
    job.setTimeoutSec(timeoutSec);
    return jobCrudStore.save(job);
  }
}
