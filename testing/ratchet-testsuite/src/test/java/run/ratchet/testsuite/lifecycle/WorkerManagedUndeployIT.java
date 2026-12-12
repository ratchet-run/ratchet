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

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import jakarta.transaction.Status;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import org.jboss.arquillian.container.test.api.Deployer;
import org.jboss.arquillian.container.test.api.Deployment;
import org.jboss.arquillian.container.test.api.RunAsClient;
import org.jboss.arquillian.junit5.ArquillianExtension;
import org.jboss.arquillian.test.api.ArquillianResource;
import org.jboss.shrinkwrap.api.ShrinkWrap;
import org.jboss.shrinkwrap.api.spec.WebArchive;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.extension.ExtendWith;
import run.ratchet.ri.cdi.internal.ObservedManagedExecutorProvider;
import run.ratchet.store.entity.JobExecutionEntity;
import run.ratchet.testsuite.app.TestJobService;
import run.ratchet.testsuite.infra.JdbcContainerExtension;
import run.ratchet.testsuite.lifecycle.WorkerManagedUndeployFixture.Fixture;
import run.ratchet.testsuite.util.RatchetArchiveBuilder;

/** Observes an ordinary batch child that returns after client-driven WildFly undeploy. */
@ExtendWith(ArquillianExtension.class)
@EnabledIfSystemProperty(named = "testsuite.profile", matches = "wildfly-ee11-managed")
@EnabledIfSystemProperty(named = "ratchet.test.db.type", matches = "mysql")
@RunAsClient
public class WorkerManagedUndeployIT {
  private static final String DEPLOYMENT = "ratchet-undeploy-observation";
  private static final Duration GRACE = Duration.ofSeconds(10);
  private static Path observationRoot;
  private static Path clientDirectory;

  @ArquillianResource private Deployer deployer;

  @Deployment(name = DEPLOYMENT, managed = false, testable = false)
  public static WebArchive deployment() throws Exception {
    observationRoot = Files.createTempDirectory(Path.of("target"), DEPLOYMENT).toAbsolutePath();
    WebArchive war = ShrinkWrap.create(WebArchive.class, DEPLOYMENT + ".war");
    return RatchetArchiveBuilder.forArchive(war)
        .addRatchetDependencies("wildfly-ee11-managed", "mysql")
        .addClasses(
            WorkerManagedUndeployFixture.class,
            ObservedManagedExecutorProvider.class,
            TestJobService.class)
        .addClasses(WorkerManagedUndeployFixture.class.getDeclaredClasses())
        .addClasses(ObservedManagedExecutorProvider.class.getDeclaredClasses())
        .addStoreInfrastructure()
        .addResource(observationRoot.toString(), "undeploy-observation-directory")
        .addResource(
            RatchetArchiveBuilder.testRuntimeConfigContent(
                "mysql", Map.of("ratchet.lifecycle.shutdown-timeout", GRACE.toString())),
            "ratchet-testsuite.properties")
        .addBeansXml()
        .build();
  }

  @BeforeEach
  void createObservationDirectory() throws IOException {
    clientDirectory = Files.createTempDirectory(observationRoot, "run-");
    Files.writeString(observationRoot.resolve("active"), clientDirectory.getFileName().toString());
  }

  @Test
  void lateBatchChildReturnsAfterActualUndeployWithoutChangingItsReleasedClaim() throws Exception {
    assertMetadataLockProbeRecognizesAnOpenTransaction();
    deployer.deploy(DEPLOYMENT);
    boolean undeployRequested = false;
    try {
      UUID parent = submitBatch(false);
      UUID jobId = awaitChild();
      ClaimSnapshot running = readClaim(jobId);
      Files.writeString(clientDirectory.resolve("durable-while-running"), running.toString());
      assertEquals("RUNNING", running.queueStatus());
      assertEquals("RUNNING", running.executionStatus());
      assertEquals(parent.toString().replace("-", "").toUpperCase(Locale.ROOT), running.parent());
      assertNotNull(running.owner());
      assertTrue(running.claimSeq() > 0);
      assertEquals(0, running.attempts());

      undeployRequested = true;
      deployer.undeploy(DEPLOYMENT);
      Fixture.await(clientDirectory, "shutdown-interrupt", Duration.ofSeconds(5));
      assertFalse(Files.exists(clientDirectory.resolve("body-returned")));
      ClaimSnapshot released = readClaim(jobId);
      Files.writeString(clientDirectory.resolve("durable-before-body-return"), released.toString());
      assertEquals("PENDING", released.queueStatus());
      assertNull(released.owner());
      assertNull(released.terminalStatus());
      assertEquals(running.claimSeq(), released.claimSeq());
      assertEquals(running.attempts(), released.attempts());
      assertEquals(running.parent(), released.parent());
      assertEquals(running.executionId(), released.executionId());
      assertEquals("FAILED", released.executionStatus());
      assertNotNull(released.executionEnd());
      assertEquals(JobExecutionEntity.SHUTDOWN_RELEASE_ERROR_MESSAGE, released.executionError());
      Files.createFile(clientDirectory.resolve("undeploy-returned"));
      Files.createFile(clientDirectory.resolve("release"));

      Fixture.await(clientDirectory, "body-returned", Duration.ofSeconds(5));
      assertEquals(jobId.toString(), Files.readString(clientDirectory.resolve("body-returned")));
      List<Properties> callbacks = awaitCallbacks();
      ClaimSnapshot after = readClaim(jobId);
      Files.writeString(clientDirectory.resolve("durable-after-body-return"), after.toString());
      assertAll(
          () -> assertEquals(released, after),
          () -> assertCallback(jobId, callbacks, true),
          WorkerManagedUndeployIT::acquireExclusiveSchedulerLocks);
    } finally {
      releaseAndUndeployIfNeeded(undeployRequested);
    }
  }

  @Test
  void batchChildCompletesWhenReleasedDuringShutdownGrace() throws Exception {
    Files.createFile(clientDirectory.resolve("within-grace"));
    deployer.deploy(DEPLOYMENT);
    boolean undeployRequested = false;
    var releaseDuringShutdown =
        new FutureTask<Void>(
            () -> {
              Fixture.await(clientDirectory, "shutdown", Duration.ofSeconds(20));
              Files.createFile(clientDirectory.resolve("release"));
              return null;
            });
    var releaser = new Thread(releaseDuringShutdown, "ratchet-undeploy-fixture-release");
    try {
      UUID parent = submitBatch(false);
      UUID jobId = awaitChild();
      releaser.start();
      undeployRequested = true;
      deployer.undeploy(DEPLOYMENT);
      releaseDuringShutdown.get(5, TimeUnit.SECONDS);
      ClaimSnapshot completed = readClaim(jobId);
      assertEquals("SUCCEEDED", completed.terminalStatus());
      assertEquals(0, completed.terminalAttempts());
      assertEquals("SUCCEEDED", completed.executionStatus());
      assertNull(completed.queueStatus());
      assertEquals(parent.toString().replace("-", "").toUpperCase(Locale.ROOT), completed.parent());
      assertCallback(jobId, awaitCallbacks(), false);
      acquireExclusiveSchedulerLocks();
    } finally {
      releaser.interrupt();
      releaseAndUndeployIfNeeded(undeployRequested);
    }
  }

  @Test
  void acceptedBatchProgressReturnsAfterActualUndeployWithoutHoldingSchedulerLocks()
      throws Exception {
    deployer.deploy(DEPLOYMENT);
    boolean undeployRequested = false;
    try {
      UUID parent = submitBatch(true);
      UUID jobId = awaitChild();
      Fixture.await(clientDirectory, "followup-entered", Duration.ofSeconds(20));
      assertEquals(
          parent.toString(), Files.readString(clientDirectory.resolve("followup-entered")));
      ClaimSnapshot completed = readClaim(jobId);
      assertEquals("SUCCEEDED", completed.terminalStatus());
      assertEquals(0, completed.terminalAttempts());
      assertNull(completed.queueStatus());
      String[] transaction =
          Files.readString(clientDirectory.resolve("followup-transaction")).split(",");
      assertEquals(3, transaction.length);
      assertTrue(Long.parseLong(transaction[2]) > 0);
      SQLException lockFailure = probeLocksDuringFollowup();

      undeployRequested = true;
      deployer.undeploy(DEPLOYMENT);
      assertFalse(Files.exists(clientDirectory.resolve("followup-returned")));
      Files.createFile(clientDirectory.resolve("undeploy-returned"));
      Files.createFile(clientDirectory.resolve("release"));
      Fixture.await(clientDirectory, "followup-returned", Duration.ofSeconds(5));
      assertEquals(
          parent.toString(), Files.readString(clientDirectory.resolve("followup-returned")));
      ClaimSnapshot after = readClaim(jobId);
      assertEquals(completed.executionId(), after.executionId());
      assertEquals("SUCCEEDED", after.terminalStatus());
      assertEquals(completed.terminalAttempts(), after.terminalAttempts());
      assertNull(after.queueStatus());
      assertAll(
          () -> assertEquals(Integer.toString(Status.STATUS_NO_TRANSACTION), transaction[0]),
          () -> assertEquals("false", transaction[1]),
          () -> assertNull(lockFailure, "Scheduler tables must be lockable during the callback"),
          () -> assertCallback(jobId, awaitCallbacks(), true),
          () -> {
            acquireExclusiveSchedulerLocks();
            Files.createFile(clientDirectory.resolve("followup-lock-released"));
          });
    } finally {
      releaseAndUndeployIfNeeded(undeployRequested);
    }
  }

  private SQLException probeLocksDuringFollowup() throws IOException {
    try {
      acquireExclusiveSchedulerLocks();
      Files.createFile(clientDirectory.resolve("followup-lock-available"));
      return null;
    } catch (SQLException failure) {
      Files.writeString(
          clientDirectory.resolve("followup-lock-held"), Integer.toString(failure.getErrorCode()));
      return failure;
    }
  }

  private static UUID submitBatch(boolean holdFollowup) throws IOException, InterruptedException {
    // Arquillian's named WildFly EE11 managed profile applies a 21000 HTTP port offset.
    var endpoint =
        URI.create(
            "http://127.0.0.1:29080/"
                + DEPLOYMENT
                + "/submit"
                + (holdFollowup ? "?hold=followup" : ""));
    var reply =
        HttpClient.newHttpClient()
            .send(
                HttpRequest.newBuilder(endpoint)
                    .timeout(Duration.ofSeconds(15))
                    .POST(HttpRequest.BodyPublishers.noBody())
                    .build(),
                HttpResponse.BodyHandlers.ofString());
    assertEquals(200, reply.statusCode());
    return UUID.fromString(reply.body());
  }

  private static UUID awaitChild() throws IOException, InterruptedException {
    Fixture.await(clientDirectory, "entered", Duration.ofSeconds(20));
    return UUID.fromString(Files.readString(clientDirectory.resolve("entered")));
  }

  private void releaseAndUndeployIfNeeded(boolean undeployRequested) throws IOException {
    if (!Files.exists(clientDirectory.resolve("release"))) {
      Files.createFile(clientDirectory.resolve("release"));
    }
    if (!undeployRequested) {
      deployer.undeploy(DEPLOYMENT);
    }
  }

  private static List<Properties> awaitCallbacks() throws IOException, InterruptedException {
    long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
    while (true) {
      var callbacks = new ArrayList<Properties>();
      try (var files = Files.list(clientDirectory)) {
        for (Path file :
            files
                .filter(path -> path.getFileName().toString().startsWith("callback-"))
                .sorted()
                .toList()) {
          var properties = new Properties();
          try (var input = Files.newBufferedReader(file)) {
            properties.load(input);
          }
          callbacks.add(properties);
        }
      }
      if (callbacks.stream().anyMatch(WorkerManagedUndeployIT::afterBodyRelease)
          || System.nanoTime() >= deadline) return callbacks;
      Thread.sleep(10);
    }
  }

  private static boolean afterBodyRelease(Properties callback) {
    return Long.parseLong(callback.getProperty("releaseAfterShutdownNanos")) >= 0;
  }

  private static void assertCallback(UUID jobId, List<Properties> callbacks, boolean afterGrace) {
    var observed = callbacks.stream().filter(WorkerManagedUndeployIT::afterBodyRelease).toList();
    assertEquals(1, observed.size(), callbacks.toString());
    Properties callback = observed.get(0);
    String receipt = callback.toString();
    assertEquals(jobId.toString(), callback.getProperty("jobId"), receipt);
    assertEquals("none", callback.getProperty("failureType"), receipt);
    assertEquals("false", callback.getProperty("futureCanceled"), receipt);
    assertEquals("true", callback.getProperty("sameWorker"), receipt);
    assertEquals("none", callback.getProperty("transactionError"), receipt);
    assertEquals(
        Integer.toString(Status.STATUS_NO_TRANSACTION),
        callback.getProperty("transactionStatus"),
        receipt);
    assertEquals("false", callback.getProperty("transactionKeyPresent"), receipt);
    long elapsed = Long.parseLong(callback.getProperty("releaseAfterShutdownNanos"));
    assertEquals(afterGrace, elapsed >= GRACE.toNanos(), receipt);
  }

  private static Connection openClientConnection() throws SQLException {
    var database = JdbcContainerExtension.getConfig();
    var options = new Properties();
    options.setProperty("user", database.username());
    options.setProperty("password", database.password());
    options.setProperty("connectTimeout", "3000");
    options.setProperty("socketTimeout", "3000");
    return DriverManager.getConnection(database.url(), options);
  }

  private static void assertMetadataLockProbeRecognizesAnOpenTransaction() throws SQLException {
    try (var connection = openClientConnection();
        var statement = connection.createStatement()) {
      connection.setAutoCommit(false);
      try (var row = statement.executeQuery("SELECT COUNT(*) FROM scheduler_batch")) {
        assertTrue(row.next());
      }
      try {
        SQLException timeout =
            assertThrows(
                SQLException.class, WorkerManagedUndeployIT::acquireExclusiveSchedulerLocks);
        assertEquals(1205, timeout.getErrorCode());
      } finally {
        connection.rollback();
      }
    }
    acquireExclusiveSchedulerLocks();
  }

  private static void acquireExclusiveSchedulerLocks() throws SQLException {
    try (var connection = openClientConnection();
        var statement = connection.createStatement()) {
      statement.execute("SET SESSION lock_wait_timeout = 2");
      statement.execute(
          """
          LOCK TABLES scheduler_batch WRITE, scheduler_job WRITE, scheduler_job_queue WRITE,
                      scheduler_job_tag WRITE, scheduler_workflow_condition WRITE
          """);
      statement.execute("UNLOCK TABLES");
    }
  }

  private static ClaimSnapshot readClaim(UUID jobId) {
    try (var connection = openClientConnection();
        var statement =
            connection.prepareStatement(
                """
                SELECT j.terminal_status, q.status, q.claim_seq, q.attempts, q.picked_by,
                       HEX(j.depends_on), HEX(e.id), e.status, e.error_message, q.version, e.ended_at,
                       j.total_attempts
                FROM scheduler_job j
                LEFT JOIN scheduler_job_queue q ON q.job_id = j.job_id
                LEFT JOIN scheduler_job_execution e ON e.job_id = j.job_id
                WHERE j.job_id = UNHEX(?)
                """)) {
      statement.setString(1, jobId.toString().replace("-", ""));
      try (var row = statement.executeQuery()) {
        if (!row.next()) throw new IllegalStateException("No committed child row");
        var snapshot =
            new ClaimSnapshot(
                row.getString(1),
                row.getString(2),
                row.getObject(3, Long.class),
                row.getObject(4, Integer.class),
                row.getString(5),
                row.getString(6),
                row.getString(7),
                row.getString(8),
                row.getString(9),
                row.getObject(10, Integer.class),
                row.getString(11),
                row.getObject(12, Integer.class));
        assertFalse(row.next(), "Expected a single execution history row");
        return snapshot;
      }
    } catch (SQLException e) {
      throw new IllegalStateException("Client JDBC observation failed: " + e.getClass().getName());
    }
  }

  private record ClaimSnapshot(
      String terminalStatus,
      String queueStatus,
      Long claimSeq,
      Integer attempts,
      String owner,
      String parent,
      String executionId,
      String executionStatus,
      String executionError,
      Integer queueVersion,
      String executionEnd,
      Integer terminalAttempts) {}
}
