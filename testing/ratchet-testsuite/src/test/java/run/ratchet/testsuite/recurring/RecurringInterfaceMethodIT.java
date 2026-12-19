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

import jakarta.inject.Inject;
import java.time.Duration;
import java.util.Set;
import org.jboss.arquillian.container.test.api.Deployment;
import org.jboss.shrinkwrap.api.spec.WebArchive;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import run.ratchet.ri.core.RecurringScheduler;
import run.ratchet.testsuite.app.InterfaceRecurringJobs;
import run.ratchet.testsuite.app.TestCleanupStrategy;
import run.ratchet.testsuite.app.TestJobService;
import run.ratchet.testsuite.util.BaseRatchetIT;
import run.ratchet.testsuite.util.RatchetArchiveBuilder;

/** Recurring methods declared on interfaces, or on a bean that an alternative replaces, run. */
class RecurringInterfaceMethodIT extends BaseRatchetIT {

  @Inject private RecurringScheduler recurringScheduler;

  @Inject private TestCleanupStrategy cleanupStrategy;

  @Deployment
  public static WebArchive createDeployment() {
    String dbType = System.getProperty("ratchet.test.db.type", "mysql");
    String profile = System.getProperty("testsuite.profile", "wildfly-managed");

    return RatchetArchiveBuilder.create()
        .addRatchetDependencies(profile, dbType)
        .addClasses(InterfaceRecurringJobs.class, TestJobService.class)
        .addClasses(InterfaceRecurringJobs.class.getDeclaredClasses())
        .addStoreInfrastructure()
        .addBeansXml()
        .build();
  }

  @AfterEach
  void stopRecurringScheduler() {
    recurringScheduler.stop();
  }

  @Test
  void interfaceMethodsAndReplacementBean_shouldRun() {
    await()
        .atMost(Duration.ofSeconds(30))
        .pollInterval(Duration.ofSeconds(1))
        .untilAsserted(
            () ->
                assertEquals(
                    Set.of("abstract", "default", "replacement"),
                    InterfaceRecurringJobs.executed()));
  }

  @Override
  @BeforeEach
  protected void truncateAll() {
    // The @Recurring masters are registered during CDI startup, so keep them. Clear only the
    // scheduler lease so residue from a previous deployment cannot block polling.
    cleanupStrategy.deleteSchedulerLock("recurringScheduler");
  }
}
