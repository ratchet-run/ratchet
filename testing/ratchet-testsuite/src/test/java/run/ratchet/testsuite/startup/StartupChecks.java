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
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.HashSet;
import org.jboss.arquillian.container.test.api.Deployer;
import run.ratchet.testsuite.infra.JdbcContainerExtension;

/** All database observations use JDBC in the test JVM, outside the application's transactions. */
final class StartupChecks {
  // The SQL provider is package-private and only present under SQL profiles.
  static final String DEFAULT_PROVIDER = "run.ratchet.store.sql.api.SqlEntityManagerProvider";
  // GlassFish 8.0.1 can drop a job task while an application deploys. Ratchet returns its claim
  // after 30 seconds, and the job then runs again on the next poll.
  private static final Duration TIMEOUT = Duration.ofSeconds(90);

  private StartupChecks() {}

  static String deploymentFailure(Deployer deployer, StartupDeployment app) {
    try {
      deployer.deploy(app.name());
    } catch (Exception failure) {
      var trace = new StringWriter();
      failure.printStackTrace(new PrintWriter(trace));
      return trace.toString();
    }
    deployer.undeploy(app.name());
    return fail("Expected deployment to fail for " + app.name());
  }

  static void assertNoHeartbeat(StartupDeployment app) throws SQLException {
    var config = JdbcContainerExtension.getConfig();
    try (var db = DriverManager.getConnection(config.url(), config.username(), config.password())) {
      assertEquals(
          0,
          count(db, "SELECT COUNT(*) FROM scheduler_node WHERE node_id = ?", app.nodeId()),
          "Found a heartbeat after failed deployment of " + app.name());
    }
  }

  @FunctionalInterface
  interface Check {
    void run(Connection db) throws Exception;
  }

  static void withStartedDeployment(Deployer deployer, StartupDeployment app, Check check)
      throws Exception {
    var config = JdbcContainerExtension.getConfig();
    try (var db = DriverManager.getConnection(config.url(), config.username(), config.password())) {
      // The previous deployment may have left the recurring scheduler's lease behind.
      delete(db, "DELETE FROM scheduler_lock WHERE lock_name = ?", "recurringScheduler");
      clean(db, app);
      deployer.deploy(app.name());
      try {
        // Never poll here. In particular, the first submit must not rescue a late start.
        assertEquals(
            1,
            count(db, "SELECT COUNT(*) FROM scheduler_node WHERE node_id = ?", app.nodeId()),
            "No committed heartbeat at deployment return for " + app.nodeId());
        check.run(db);
      } finally {
        deployer.undeploy(app.name());
        clean(db, app);
      }
    }
  }

  static void assertJobs(Deployer deployer, StartupDeployment app, int webModules, String provider)
      throws Exception {
    int containers = StartupDeployment.PROFILE.startsWith("payara") ? webModules : 1;
    assertJobs(deployer, app, webModules, provider, containers);
  }

  static void assertJobs(
      Deployer deployer,
      StartupDeployment app,
      int webModules,
      String provider,
      int expectedContainers)
      throws Exception {
    withStartedDeployment(
        deployer,
        app,
        db -> {
          if (webModules > 0) {
            var client = HttpClient.newHttpClient();
            var instances = new HashSet<String>();
            for (int i = 0; i < webModules; i++) {
              instances.add(assertWebModule(client, app.context(i), provider));
            }
            assertEquals(expectedContainers, instances.size(), "CDI instances of StartupJobs");
            for (int i = 0; i < webModules; i++) {
              awaitSubmitted(db, StartupJobs.businessKey(app.nodeId(), i));
            }
          }
          String master = "SELECT COUNT(*) FROM scheduler_recurring_job WHERE business_key = ?";
          await()
              .atMost(TIMEOUT)
              .pollInSameThread()
              .untilAsserted(
                  () ->
                      assertEquals(
                          1,
                          count(db, master, StartupJobs.SCHEDULE),
                          "The recurring master must be committed"));
          if (webModules > 0) awaitRecurringExecution(db, app);
        });
  }

  private static void awaitRecurringExecution(Connection db, StartupDeployment app) {
    String sql =
        """
        SELECT COUNT(*) FROM scheduler_recurring_job m
        JOIN scheduler_job j ON j.recurring_master_id = m.id
        JOIN scheduler_job_execution e ON e.job_id = j.job_id
        WHERE m.business_key = ? AND e.node_id = ?
          AND j.terminal_status = 'SUCCEEDED' AND e.status = 'SUCCEEDED'
        """;
    await()
        .atMost(TIMEOUT)
        .pollInSameThread()
        .untilAsserted(
            () ->
                assertTrue(
                    count(db, sql, StartupJobs.SCHEDULE, app.nodeId()) > 0,
                    "No successful recurring execution on " + app.nodeId()));
  }

  static void awaitSubmitted(Connection db, StartupDeployment app) {
    awaitSubmitted(db, app.nodeId());
  }

  private static void awaitSubmitted(Connection db, String businessKey) {
    String sql =
        """
        SELECT COUNT(*) FROM scheduler_job
        WHERE business_key = ? AND terminal_status = 'SUCCEEDED'
        """;
    await()
        .atMost(TIMEOUT)
        .pollInSameThread()
        .untilAsserted(
            () ->
                assertEquals(
                    1, count(db, sql, businessKey), "No successful submission for " + businessKey));
  }

  private static String assertWebModule(HttpClient client, String context, String provider)
      throws IOException, InterruptedException {
    var response = post(client, context, "/startup");
    assertEquals(provider + " 1", response.body(), "Expected one completed start for " + context);
    return response.headers().firstValue("X-Startup-Instance").orElseThrow();
  }

  static HttpResponse<String> post(HttpClient client, String context, String path)
      throws IOException, InterruptedException {
    // Unmanaged deployments have no URL to inject when Arquillian enriches the test instance.
    String port = System.getProperty("testsuite.http.port");
    URI endpoint = URI.create("http://127.0.0.1:" + port + "/" + context + path);
    var request = HttpRequest.newBuilder(endpoint).timeout(TIMEOUT);
    request.POST(HttpRequest.BodyPublishers.noBody());
    var response = client.send(request.build(), HttpResponse.BodyHandlers.ofString());
    assertEquals(200, response.statusCode(), "POST " + endpoint + " failed");
    return response;
  }

  private static int count(Connection db, String sql, String... parameters) throws SQLException {
    try (var query = db.prepareStatement(sql)) {
      for (int i = 0; i < parameters.length; i++) query.setString(i + 1, parameters[i]);
      try (var rows = query.executeQuery()) {
        rows.next();
        return rows.getInt(1);
      }
    }
  }

  // Remove only this fixture's rows while the app is down. A previous master must not satisfy
  // the next registration check. Queue rows and execution history cascade from scheduler_job.
  static void clean(Connection db, StartupDeployment app) throws SQLException {
    String jobs =
        """
        WHERE business_key IN (?, ?) OR recurring_master_id IN
          (SELECT id FROM scheduler_recurring_job WHERE business_key = ?)
        """;
    String schedule = StartupJobs.SCHEDULE;
    String second = StartupJobs.businessKey(app.nodeId(), 1);
    delete(
        db,
        "DELETE FROM scheduler_idempotency_key WHERE original_job_id IN (SELECT job_id FROM scheduler_job "
            + jobs
            + ")",
        app.nodeId(),
        second,
        schedule);
    delete(db, "DELETE FROM scheduler_job " + jobs, app.nodeId(), second, schedule);
    delete(
        db,
        """
        DELETE FROM scheduler_job_tag WHERE job_id IN
          (SELECT id FROM scheduler_recurring_job WHERE business_key = ?)
        """,
        schedule);
    delete(
        db,
        "DELETE FROM scheduler_business_key_reservation WHERE business_key IN (?, ?, ?)",
        app.nodeId(),
        second,
        schedule);
    delete(db, "DELETE FROM scheduler_recurring_job WHERE business_key = ?", schedule);
    delete(db, "DELETE FROM scheduler_lock WHERE owner_node = ?", app.nodeId());
    delete(db, "DELETE FROM scheduler_node WHERE node_id = ?", app.nodeId());
  }

  private static void delete(Connection db, String sql, String... parameters) throws SQLException {
    try (var delete = db.prepareStatement(sql)) {
      for (int i = 0; i < parameters.length; i++) delete.setString(i + 1, parameters[i]);
      delete.executeUpdate();
    }
  }
}
