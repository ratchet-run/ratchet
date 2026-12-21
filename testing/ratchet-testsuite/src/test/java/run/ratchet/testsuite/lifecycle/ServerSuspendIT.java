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
package run.ratchet.testsuite.lifecycle;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertTrue;

import jakarta.inject.Inject;
import java.lang.management.ManagementFactory;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.Map;
import javax.management.MBeanParameterInfo;
import javax.management.ObjectName;
import org.jboss.arquillian.container.test.api.Deployment;
import org.jboss.shrinkwrap.api.spec.WebArchive;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import run.ratchet.api.JobHandle;
import run.ratchet.api.JobStatus;
import run.ratchet.spi.NodeIdentityProvider;
import run.ratchet.store.spi.JobCrudStore;
import run.ratchet.store.spi.NodeStore;
import run.ratchet.testsuite.app.CronTestJobs;
import run.ratchet.testsuite.app.SimpleJob;
import run.ratchet.testsuite.app.SlowJob;
import run.ratchet.testsuite.app.TestJobService;
import run.ratchet.testsuite.util.BaseRatchetIT;
import run.ratchet.testsuite.util.JobAssertions;
import run.ratchet.testsuite.util.RatchetArchiveBuilder;

/** WildFly drops a one-time scheduled task that comes due while the server is suspended. */
@EnabledIf("onWildFly")
class ServerSuspendIT extends BaseRatchetIT {

  /** Leaves a slow server this long to suspend before the timer is due. */
  private static final Duration DUE_WHILE_SUSPENDED = Duration.ofSeconds(8);

  /** Much shorter than the orphan grace. */
  private static final Duration SUSPENSION = Duration.ofSeconds(10);

  @Inject private TestJobService jobs;
  @Inject private JobCrudStore jobStore;
  @Inject private NodeStore nodes;
  @Inject private NodeIdentityProvider identity;

  @Deployment
  public static WebArchive createDeployment() {
    String dbType = System.getProperty("ratchet.test.db.type", "mysql");
    String profile = System.getProperty("testsuite.profile", "wildfly-managed");

    return RatchetArchiveBuilder.create()
        .addRatchetDependencies(profile, dbType)
        .addClasses(CronTestJobs.class, SimpleJob.class, SlowJob.class, TestJobService.class)
        .addStoreInfrastructure()
        .addResource(
            RatchetArchiveBuilder.testRuntimeConfigContent(
                dbType,
                Map.of(
                    "ratchet.node.heartbeat-interval-seconds", "2",
                    "ratchet.node.orphan-grace-seconds", "60")),
            "ratchet-testsuite.properties")
        .addBeansXml()
        .build();
  }

  @Test
  void hardTimeoutAndHeartbeatContinueAfterTheServerResumes() throws Exception {
    // The cleanup before the test removed the node's row. The next heartbeat writes it again.
    await()
        .atMost(Duration.ofSeconds(30))
        .until(() -> nodes.findNodeById(identity.getNodeId()).isPresent());
    SlowJob.reset();
    JobHandle slow =
        jobs.enqueue(SlowJob::execute).withTimeout(DUE_WHILE_SUSPENDED).withMaxRetries(0).submit();
    await().atMost(Duration.ofSeconds(30)).until(SlowJob::hasStarted);

    whileSuspended(
        () -> {
          assertTrue(heartbeatAge().toSeconds() >= 5, "no heartbeat runs while suspended");
          JobAssertions.assertJobStatus(jobStore, slow, JobStatus.RUNNING);
        });
    Instant resumed = Instant.now();

    assertAll(
        () -> JobAssertions.assertJobFailed(jobStore, slow),
        () ->
            await("the heartbeat runs again")
                .atMost(Duration.ofSeconds(30))
                .until(() -> lastHeartbeat().isAfter(resumed)));
  }

  @Test
  void recurringJobsFireAgainAfterTheServerResumes() throws Exception {
    CronTestJobs.reset();
    jobs.scheduleRecurring("0/1 * * * * ?", ZoneOffset.UTC, CronTestJobs::tick).submit();
    await().atMost(Duration.ofSeconds(30)).until(() -> CronTestJobs.tickCount() >= 3);

    whileSuspended(() -> {});
    int ticks = CronTestJobs.tickCount();

    await("recurring jobs fire again")
        .atMost(Duration.ofSeconds(30))
        .until(() -> CronTestJobs.tickCount() >= ticks + 5);
  }

  @Test
  void pollerFindsAJobThatCameDueWhileSuspended() throws Exception {
    // A delayed job does not wake the poller, so only a planned poll can find this one.
    JobHandle delayed = jobs.schedule(DUE_WHILE_SUSPENDED, SimpleJob::execute).submit();

    whileSuspended(() -> JobAssertions.assertJobStatus(jobStore, delayed, JobStatus.PENDING));

    JobAssertions.assertJobCompleted(jobStore, delayed);
  }

  static boolean onWildFly() {
    // The client sees the Maven profile. The server JVM does not, but it has its home directory.
    return System.getProperty("testsuite.profile", "").startsWith("wildfly")
        || System.getProperty("jboss.home.dir") != null;
  }

  private static void whileSuspended(Runnable checks) throws Exception {
    try (AutoCloseable resume = () -> changeServerState("resume", "RUNNING")) {
      changeServerState("suspend", "SUSPEND");
      Thread.sleep(SUSPENSION.toMillis());
      checks.run();
    }
  }

  private Instant lastHeartbeat() {
    return nodes.findNodeById(identity.getNodeId()).orElseThrow().getLastHeartbeat();
  }

  private Duration heartbeatAge() {
    return Duration.between(lastHeartbeat(), Instant.now());
  }

  private static void changeServerState(String operation, String expectedState) throws Exception {
    var beans = ManagementFactory.getPlatformMBeanServer();
    var server = new ObjectName("jboss.as:management-root=server");
    // The parameters differ between WildFly versions. All of them are optional.
    String[] types =
        Arrays.stream(beans.getMBeanInfo(server).getOperations())
            .filter(candidate -> candidate.getName().equals(operation))
            .findFirst()
            .map(
                found ->
                    Arrays.stream(found.getSignature())
                        .map(MBeanParameterInfo::getType)
                        .toArray(String[]::new))
            .orElseThrow();
    beans.invoke(server, operation, new Object[types.length], types);
    String state = beans.getAttribute(server, "suspendState").toString();
    assertTrue(state.startsWith(expectedState), state);
  }
}
