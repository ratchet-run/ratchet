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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import jakarta.enterprise.context.Dependent;
import jakarta.inject.Inject;
import jakarta.transaction.Status;
import jakarta.transaction.TransactionSynchronizationRegistry;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.naming.InitialContext;
import javax.naming.NamingException;
import org.jboss.arquillian.container.test.api.Deployment;
import org.jboss.shrinkwrap.api.spec.WebArchive;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import run.ratchet.api.JobContext;
import run.ratchet.api.JobStatus;
import run.ratchet.ri.cdi.RatchetLifecycle;
import run.ratchet.ri.core.JobExecutorService;
import run.ratchet.spi.SchedulerLifecycleHook;
import run.ratchet.store.entity.JobExecutionEntity;
import run.ratchet.store.entity.JobExecutionEntity.ExecutionStatus;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.spi.JobAuditStore;
import run.ratchet.store.spi.JobCrudStore;
import run.ratchet.testsuite.app.TestJobService;
import run.ratchet.testsuite.util.BaseRatchetIT;
import run.ratchet.testsuite.util.RatchetArchiveBuilder;
import run.ratchet.testsuite.util.StoreCallGate;

/** Observes a cooperative body on managed shutdown while the WAR's CDI context is still live. */
@EnabledIfSystemProperty(named = "testsuite.profile", matches = "wildfly-ee11-managed")
@EnabledIfSystemProperty(named = "ratchet.test.db.type", matches = "mysql")
public class WorkerGraceExpiryIT extends BaseRatchetIT {

  private static final Duration GRACE = Duration.ofMillis(250);

  @Inject private TestJobService jobs;
  @Inject private RatchetLifecycle lifecycle;
  @Inject private JobExecutorService executor;
  @Inject private JobCrudStore store;
  @Inject private JobAuditStore audit;

  @Deployment
  public static WebArchive deployment() {
    String db = System.getProperty("ratchet.test.db.type", "mysql");
    String profile = System.getProperty("testsuite.profile", "wildfly-ee11-managed");
    return RatchetArchiveBuilder.create()
        .addRatchetDependencies(profile, db)
        .addClasses(Work.class, BodyExit.class, ShutdownTime.class, TestJobService.class)
        .addStoreInfrastructure()
        .addStoreCallGate()
        .addResource(
            RatchetArchiveBuilder.testRuntimeConfigContent(
                db, Map.of("ratchet.lifecycle.shutdown-timeout", GRACE.toString())),
            "ratchet-testsuite.properties")
        .addBeansXml()
        .build();
  }

  @Test
  void cooperativeBatchChildReturnsAfterGraceWithoutFurtherCoveredStoreCalls() throws Exception {
    var parent = jobs.enqueueBatch("shutdown-grace").forEach(List.of("child"), Work::run).submit();
    try {
      assertTrue(Work.entered.await(20, TimeUnit.SECONDS));
      UUID childId = Work.jobId;
      var claimed = store.findById(childId).orElseThrow();
      assertEquals(JobExecutionType.BATCH_CHILD, claimed.getJobType());
      assertEquals(parent.id(), claimed.getDependsOn());
      assertEquals(JobStatus.RUNNING, claimed.getStatus());
      assertNotNull(claimed.getPickedBy());
      assertTrue(claimed.getClaimSeq() > 0);
      var running = audit.findLatestExecution(childId).orElseThrow();
      assertEquals(ExecutionStatus.RUNNING, running.getStatus());
      assertTrue(StoreCallGate.calledOn(childId, "findById", Work.worker));
      List<String> coveredCalls = StoreCallGate.calls(childId);

      lifecycle.onShutdown();

      assertTrue(executor.awaitIdle(Duration.ZERO), "the Ratchet runner must already have exited");
      var exit = Work.exit;
      assertNotNull(exit, "the body must exit through ordinary shutdown interruption");
      assertSame(Work.worker, exit.thread());
      assertTrue(ShutdownTime.startedAt != 0);
      assertTrue(exit.at() - ShutdownTime.startedAt >= GRACE.toNanos());
      assertEquals(Status.STATUS_NO_TRANSACTION, exit.transactionStatus());
      assertFalse(exit.transactionKeyPresent());
      assertEquals(1, Work.invocations.get());
      assertEquals(coveredCalls, StoreCallGate.calls(childId));

      var released = store.findById(childId).orElseThrow();
      assertEquals(JobStatus.PENDING, released.getStatus());
      assertNull(released.getPickedBy());
      assertEquals(claimed.getClaimSeq(), released.getClaimSeq());
      assertEquals(claimed.getAttempts(), released.getAttempts());
      var executions = audit.findExecutionsByJobId(childId, 2, 0);
      assertEquals(1, executions.size());
      var ended = executions.get(0);
      assertEquals(running.getId(), ended.getId());
      assertEquals(ExecutionStatus.FAILED, ended.getStatus());
      assertEquals(JobExecutionEntity.SHUTDOWN_RELEASE_ERROR_MESSAGE, ended.getErrorMessage());
    } finally {
      Work.release.countDown();
    }
  }

  public static class Work {
    static final CountDownLatch entered = new CountDownLatch(1);
    static final CountDownLatch release = new CountDownLatch(1);
    static final AtomicInteger invocations = new AtomicInteger();
    static volatile UUID jobId;
    static volatile Thread worker;
    static volatile BodyExit exit;

    public static void run(String item) {
      invocations.incrementAndGet();
      jobId = JobContext.current().jobId();
      worker = Thread.currentThread();
      TransactionSynchronizationRegistry transactions;
      try {
        transactions = InitialContext.doLookup("java:comp/TransactionSynchronizationRegistry");
      } catch (NamingException e) {
        throw new IllegalStateException("Transaction registry is unavailable on the worker", e);
      }
      entered.countDown();
      try {
        release.await(10, TimeUnit.SECONDS);
      } catch (InterruptedException shutdown) {
        exit =
            new BodyExit(
                Thread.currentThread(),
                System.nanoTime(),
                transactions.getTransactionStatus(),
                transactions.getTransactionKey() != null);
        Thread.currentThread().interrupt();
      }
    }
  }

  record BodyExit(Thread thread, long at, int transactionStatus, boolean transactionKeyPresent) {}

  @Dependent
  public static class ShutdownTime implements SchedulerLifecycleHook {
    static volatile long startedAt;

    @Override
    public void beforeStop() {
      startedAt = System.nanoTime();
    }
  }
}
