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

import jakarta.annotation.Priority;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Alternative;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicReference;
import org.jboss.arquillian.container.test.api.Deployment;
import org.jboss.shrinkwrap.api.spec.WebArchive;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import run.ratchet.api.JobHandle;
import run.ratchet.api.JobStatus;
import run.ratchet.ri.core.DrainController;
import run.ratchet.ri.core.JobTransaction;
import run.ratchet.ri.core.PollerScheduler;
import run.ratchet.ri.core.internal.PollerCycleExecutor;
import run.ratchet.store.dto.JobClaimDto;
import run.ratchet.store.spi.JobCrudStore;
import run.ratchet.store.spi.RatchetEntityManagerProvider;
import run.ratchet.testsuite.app.SimpleJob;
import run.ratchet.testsuite.app.TestJobService;
import run.ratchet.testsuite.app.TestTransactionRunner;
import run.ratchet.testsuite.util.BaseRatchetIT;
import run.ratchet.testsuite.util.JobAssertions;
import run.ratchet.testsuite.util.PollerControl;
import run.ratchet.testsuite.util.RatchetArchiveBuilder;

@EnabledIfSystemProperty(
    named = "ratchet.test.db.type",
    matches = "mysql|postgresql|oracle|sqlserver")
public class LostClaimCommitIT extends BaseRatchetIT {

  private static final Duration EXECUTION_TIMEOUT = Duration.ofSeconds(10);

  @Inject private JobCrudStore jobCrudStore;
  @Inject private PollerCycleExecutor pollerCycleExecutor;
  @Inject private PollerScheduler pollerScheduler;
  @Inject private TestJobService jobService;
  @Inject private TestTransactionRunner txRunner;

  @Inject private LostReply fault;
  @Inject private DrainController drain;
  @Inject private RatchetEntityManagerProvider entityManagers;

  @Deployment
  public static WebArchive createDeployment() {
    String dbType = System.getProperty("ratchet.test.db.type", "mysql");
    String profile = System.getProperty("testsuite.profile", "wildfly-managed");

    return RatchetArchiveBuilder.create()
        .addRatchetDependencies(profile, dbType)
        .addClasses(SimpleJob.class, TestJobService.class, LostReply.class, Carrier.class)
        .addStoreInfrastructure()
        .addBeansXml()
        .build();
  }

  @Override
  @BeforeEach
  protected void truncateAll() throws Exception {
    PollerControl.stopAndAwait(pollerScheduler);
    super.truncateAll();
  }

  @BeforeEach
  void resetJobs() {
    SimpleJob.resetCount();
  }

  @Test
  void lostReplyReleasesTheCommittedClaimBeforeExecution() {
    JobHandle handle = txRunner.call(() -> jobService.enqueue(SimpleJob::execute).submit());
    fault.arm(handle.id());
    pollerCycleExecutor.tick();
    assertTrue(fault.fired());
    var running = txRunner.call(() -> jobCrudStore.findById(handle.id()).orElseThrow());
    assertEquals(JobStatus.RUNNING, running.getStatus());
    assertEquals(1L, running.getClaimSeq());
    assertEquals(0, SimpleJob.getInvocationCount());

    drain.setDraining(true);
    try {
      pollerCycleExecutor.tick();
      txRunner.run(
          () -> {
            var pending = jobCrudStore.findById(handle.id()).orElseThrow();
            assertEquals(JobStatus.PENDING, pending.getStatus());
            assertEquals(running.getClaimSeq(), pending.getClaimSeq());
            // This deployment has one queued job. Completion deletes its queue row.
            var crashes =
                (Number)
                    entityManagers
                        .getEntityManager()
                        .createNativeQuery("SELECT crash_count FROM scheduler_job_queue")
                        .getSingleResult();
            assertEquals(0, crashes.intValue());
          });
      assertEquals(0, SimpleJob.getInvocationCount());
    } finally {
      drain.setDraining(false);
    }
    pollerCycleExecutor.tick();
    JobAssertions.assertJobCompleted(jobCrudStore, handle, EXECUTION_TIMEOUT);
    assertEquals(1, SimpleJob.getInvocationCount());
  }

  @ApplicationScoped
  public static class Carrier {
    @Transactional(rollbackOn = Exception.class)
    public <T> T run(Callable<T> work) throws Exception {
      return work.call();
    }
  }

  @Alternative
  @Priority(1)
  @ApplicationScoped
  public static class LostReply extends JobTransaction {
    @Inject private Carrier carrier;
    private final AtomicReference<UUID> target = new AtomicReference<>();

    public void arm(UUID id) {
      target.set(id);
    }

    public boolean fired() {
      return target.get() == null;
    }

    @Override
    public <T> T run(Callable<T> work) throws Exception {
      T result = carrier.run(() -> insideCarrier(work));
      UUID id = target.get();
      if (id != null
          && result instanceof List<?> rows
          && rows.stream()
              .anyMatch(row -> row instanceof JobClaimDto claim && id.equals(claim.id()))
          && target.compareAndSet(id, null)) {
        throw new IllegalStateException("Claim commit reply lost");
      }
      return result;
    }
  }
}
