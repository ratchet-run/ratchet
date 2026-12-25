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

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.spi.CDI;
import jakarta.inject.Inject;
import jakarta.transaction.Status;
import jakarta.transaction.Synchronization;
import jakarta.transaction.TransactionSynchronizationRegistry;
import jakarta.transaction.Transactional;
import java.time.Duration;
import java.util.Map;
import javax.naming.InitialContext;
import javax.naming.NamingException;
import org.jboss.arquillian.container.test.api.Deployment;
import org.jboss.shrinkwrap.api.spec.WebArchive;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobContext;
import run.ratchet.api.JobQueryService;
import run.ratchet.api.JobStatus;
import run.ratchet.store.spi.JobStore;
import run.ratchet.testsuite.app.TestJobService;
import run.ratchet.testsuite.util.BaseRatchetIT;
import run.ratchet.testsuite.util.RatchetArchiveBuilder;

class JobLogsIT extends BaseRatchetIT {
  @Inject TestJobService scheduler;
  @Inject JobStore store;
  @Inject JobQueryService queries;
  @Inject Failure failure;

  @Deployment
  public static WebArchive createDeployment() {
    String db = System.getProperty("ratchet.test.db.type", "mysql");
    return RatchetArchiveBuilder.create()
        .addRatchetDependencies(System.getProperty("testsuite.profile", "wildfly-managed"), db)
        .addClasses(TestJobService.class, LogJob.class, Failure.class)
        .addStoreInfrastructure()
        .addResource(
            RatchetArchiveBuilder.testRuntimeConfigContent(
                db, Map.of("ratchet.logs.save-enabled", "true")),
            "ratchet-testsuite.properties")
        .addBeansXml()
        .build();
  }

  @Test
  void logsSurviveRollback() {
    var handle = scheduler.enqueue(LogJob::execute).withMaxRetries(0).submit();
    await()
        .atMost(Duration.ofSeconds(40))
        .untilAsserted(
            () -> {
              assertEquals(JobStatus.FAILED, store.findById(handle.id()).orElseThrow().getStatus());
              assertEquals(Status.STATUS_ROLLEDBACK, failure.status());
              var page = queries.getJobLogs(handle.id(), 10, 0);
              assertEquals(1, page.items().size());
              assertEquals("before rollback", page.items().get(0).message());
            });
  }

  public static class LogJob {
    public static void execute() throws NamingException {
      CDI.current().select(Failure.class).get().fail();
    }
  }

  @ApplicationScoped
  public static class Failure implements Synchronization {
    private volatile int status = Status.STATUS_UNKNOWN;

    public int status() {
      return status;
    }

    @Override
    public void beforeCompletion() {}

    @Override
    public void afterCompletion(int status) {
      this.status = status;
    }

    @Transactional
    public void fail() throws NamingException {
      TransactionSynchronizationRegistry registry =
          InitialContext.doLookup("java:comp/TransactionSynchronizationRegistry");
      registry.registerInterposedSynchronization(this);
      JobContext.current().logger().debug("ignored");
      JobContext.current().logger().info("before rollback");
      throw new IllegalStateException("rollback");
    }
  }
}
