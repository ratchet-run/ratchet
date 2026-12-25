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
package run.ratchet.testsuite.spi;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import jakarta.inject.Inject;
import java.time.Duration;
import java.util.List;
import org.jboss.arquillian.container.test.api.Deployment;
import org.jboss.shrinkwrap.api.spec.WebArchive;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.JobHandle;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobType;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.store.spi.JobCrudStore;
import run.ratchet.testsuite.app.BatchItemProcessor;
import run.ratchet.testsuite.app.ConfigurableWorkJob;
import run.ratchet.testsuite.app.FailingJob;
import run.ratchet.testsuite.app.RecordingMetricsCollector;
import run.ratchet.testsuite.app.TestJobService;
import run.ratchet.testsuite.app.TestMetricsCollectorAdapter;
import run.ratchet.testsuite.util.BaseRatchetIT;
import run.ratchet.testsuite.util.JobAssertions;
import run.ratchet.testsuite.util.RatchetArchiveBuilder;

/**
 * Verifies that the public MetricsCollector SPI receives correct core job lifecycle payloads.
 *
 * <p>needs_input: signal callbacks and success-finalization telemetry need dedicated deterministic
 * scenarios; they are intentionally not folded into this narrow lifecycle IT.
 */
class MetricsCollectorSemanticsIT extends BaseRatchetIT {

  @Inject private TestJobService jobService;

  @Inject private JobCrudStore jobCrudStore;

  @Inject private MetricsCollector metricsCollector;

  @Deployment
  public static WebArchive createDeployment() {
    String dbType = System.getProperty("ratchet.test.db.type", "mysql");
    String profile = System.getProperty("testsuite.profile", "wildfly-managed");

    return RatchetArchiveBuilder.create()
        .addRatchetDependencies(profile, dbType)
        .addClasses(
            RecordingMetricsCollector.class,
            TestMetricsCollectorAdapter.class,
            BatchItemProcessor.class,
            ConfigurableWorkJob.class,
            FailingJob.class,
            TestJobService.class)
        .addStoreInfrastructure()
        .addBeansXml()
        .build();
  }

  @BeforeEach
  void resetState() {
    RecordingMetricsCollector.reset();
    BatchItemProcessor.reset();
    ConfigurableWorkJob.reset();
    FailingJob.resetCount();
  }

  @Test
  void completedMetrics_shouldReportPositiveExecutionTime() {
    ConfigurableWorkJob.setSleepMs(100);

    JobHandle handle = jobService.enqueue(ConfigurableWorkJob::execute).submit();
    JobAssertions.assertJobCompleted(jobCrudStore, handle);

    await()
        .atMost(Duration.ofSeconds(5))
        .untilAsserted(
            () -> {
              assertInstanceOf(RecordingMetricsCollector.class, metricsCollector);
              assertEquals(1, RecordingMetricsCollector.startedEvents().size());
              var started = RecordingMetricsCollector.startedEvents().get(0);
              assertEquals(handle.id(), started.jobId());
              assertEquals(JobType.SINGLE, started.type());
              assertEquals(JobPriority.NORMAL, started.priority());

              assertEquals(1, RecordingMetricsCollector.completedEvents().size());
              var completed = RecordingMetricsCollector.completedEvents().get(0);
              assertEquals(handle.id(), completed.jobId());
              assertEquals(JobType.SINGLE, completed.type());
              assertTrue(
                  completed.executionTimeMs() >= 50,
                  "Expected a real execution duration but got " + completed.executionTimeMs());
            });
  }

  @Test
  void completedMetrics_shouldCountABatchOnceWithItsWholeDuration() {
    JobHandle handle =
        jobService
            .enqueueBatch("metrics-batch")
            .forEach(List.of("a", "b"), BatchItemProcessor::processSlowly)
            .submit();
    JobAssertions.assertBatchSucceeded(jobCrudStore, handle, Duration.ofSeconds(30));

    await()
        .atMost(Duration.ofSeconds(5))
        .untilAsserted(
            () -> {
              var completed =
                  RecordingMetricsCollector.completedEvents().stream()
                      .filter(metric -> handle.id().equals(metric.jobId()))
                      .toList();
              assertEquals(1, completed.size());
              assertEquals(JobType.BATCH, completed.get(0).type());
              assertEquals(1, RecordingMetricsCollector.batches().size());
              var batch = RecordingMetricsCollector.batches().get(0);
              assertEquals(2, batch.size());
              assertEquals(2, batch.succeeded());
              assertEquals(0, batch.failed());
              assertEquals(completed.get(0).executionTimeMs(), batch.elapsedMs());
              assertTrue(batch.childRunTimeMs() >= 100);
              assertTrue(
                  completed.get(0).executionTimeMs() >= 50,
                  "Expected the batch duration but got " + completed.get(0).executionTimeMs());
            });
  }

  @Test
  void failedMetrics_shouldUseOneBasedAttemptsWithoutDuplicateRetryCallbacks() {
    JobHandle handle =
        jobService
            .enqueue(FailingJob::execute)
            .withMaxRetries(1)
            .withBackoff(BackoffPolicy.FIXED, Duration.ofMillis(50))
            .submit();

    JobAssertions.assertJobFailed(jobCrudStore, handle);

    await()
        .atMost(Duration.ofSeconds(10))
        .untilAsserted(
            () -> {
              List<Integer> attempts =
                  RecordingMetricsCollector.failedEvents().stream()
                      .map(RecordingMetricsCollector.FailedMetric::attempt)
                      .toList();
              assertEquals(List.of(1, 2), attempts);
              assertEquals(2, RecordingMetricsCollector.failedEvents().size());
              assertTrue(
                  RecordingMetricsCollector.failedEvents().stream()
                      .allMatch(
                          metric ->
                              handle.id().equals(metric.jobId())
                                  && metric.type() == JobType.SINGLE
                                  && RuntimeException.class.getName().equals(metric.causeType())));
            });
  }
}
