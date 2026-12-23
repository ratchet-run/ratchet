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
package run.ratchet.testsuite.startup;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.http.HttpClient;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import org.jboss.arquillian.container.test.api.Deployer;
import org.jboss.arquillian.container.test.api.Deployment;
import org.jboss.arquillian.container.test.api.RunAsClient;
import org.jboss.arquillian.junit5.ArquillianExtension;
import org.jboss.arquillian.test.api.ArquillianResource;
import org.jboss.shrinkwrap.api.spec.WebArchive;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;
import org.junit.jupiter.api.extension.ExtendWith;
import run.ratchet.store.entity.JobExecutionEntity;
import run.ratchet.testsuite.app.TestRatchetOptionsProducer;
import run.ratchet.testsuite.infra.JdbcContainerExtension;

/**
 * Checks that Ratchet releases a running job's claim before undeploy returns. On GlassFish and
 * Payara the WAR defines its own pool in WEB-INF/glassfish-resources.xml.
 */
@ExtendWith(ArquillianExtension.class)
@DisabledIfSystemProperty(named = "ratchet.test.db.type", matches = "mongodb")
@RunAsClient
class UndeployReleaseIT {
  private static final String NAME = "startup-undeploy-release";
  private static final StartupDeployment APP = new StartupDeployment(NAME);

  @ArquillianResource private Deployer deployer;

  @Deployment(name = NAME, managed = false, testable = false)
  public static WebArchive war() {
    return APP.war(
        TestRatchetOptionsProducer.class,
        Map.of("ratchet.lifecycle.shutdown-timeout", "PT2S"),
        UndeployReleaseJob.class,
        UndeployReleaseServlet.class);
  }

  @Test
  void undeployReleasesTheRunningClaimWithoutChargingAnAttempt() throws Exception {
    var config = JdbcContainerExtension.getConfig();
    try (var db = DriverManager.getConnection(config.url(), config.username(), config.password())) {
      StartupChecks.clean(db, APP);
      try {
        Claim running;
        deployer.deploy(NAME);
        try {
          running = submitAndAwaitRunning(db);
        } finally {
          deployer.undeploy(NAME);
        }
        assertReleased(readClaim(db), running.attempts());
      } finally {
        StartupChecks.clean(db, APP);
      }
    }
  }

  private static Claim submitAndAwaitRunning(Connection db)
      throws IOException, InterruptedException {
    var response =
        StartupChecks.post(HttpClient.newHttpClient(), APP.context(0), "/undeploy-release");
    var jobId =
        assertDoesNotThrow(
            () -> UUID.fromString(response.body()), "The servlet did not return a job id");
    return await("Job " + jobId + " to have a running claim and execution")
        .atMost(Duration.ofSeconds(30))
        .pollInSameThread()
        .until(() -> readClaim(db), claim -> claim != null && claim.running());
  }

  private static Claim readClaim(Connection db) throws SQLException {
    String sql =
        """
        SELECT q.status, q.picked_by, q.attempts, e.status, e.error_message, e.ended_at
        FROM scheduler_job j
        JOIN scheduler_job_queue q ON q.job_id = j.job_id
        JOIN scheduler_job_execution e ON e.job_id = j.job_id
        WHERE j.business_key = ?
        """;
    try (var query = db.prepareStatement(sql)) {
      query.setString(1, APP.nodeId());
      try (var rows = query.executeQuery()) {
        if (!rows.next()) return null;
        var claim =
            new Claim(
                rows.getString(1),
                rows.getString(2),
                rows.getInt(3),
                rows.getString(4),
                rows.getString(5),
                rows.getObject(6) != null);
        assertFalse(rows.next(), "Expected exactly one execution for the submitted job");
        return claim;
      }
    }
  }

  private static void assertReleased(Claim claim, int attempts) {
    assertNotNull(claim, "The queue or execution row is missing after undeploy");
    assertEquals("PENDING", claim.queueStatus(), "The claim was not released at undeploy");
    assertNull(claim.pickedBy(), "The queue still has a claim owner after undeploy");
    assertEquals(attempts, claim.attempts(), "Undeploy changed the attempt count");
    assertEquals("FAILED", claim.executionStatus(), "Undeploy did not fail the running execution");
    assertEquals(
        JobExecutionEntity.SHUTDOWN_RELEASE_ERROR_MESSAGE,
        claim.errorMessage(),
        "The execution did not record the shutdown release");
    assertTrue(claim.ended(), "The execution has no end time after undeploy");
  }

  private record Claim(
      String queueStatus,
      String pickedBy,
      int attempts,
      String executionStatus,
      String errorMessage,
      boolean ended) {
    boolean running() {
      return "RUNNING".equals(queueStatus) && pickedBy != null && "RUNNING".equals(executionStatus);
    }
  }
}
