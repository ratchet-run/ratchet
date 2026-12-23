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
package run.ratchet.testsuite.mariadb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.TreeSet;
import org.jboss.arquillian.container.test.api.Deployer;
import org.jboss.arquillian.container.test.api.Deployment;
import org.jboss.arquillian.container.test.api.RunAsClient;
import org.jboss.arquillian.junit5.ArquillianExtension;
import org.jboss.arquillian.test.api.ArquillianResource;
import org.jboss.shrinkwrap.api.spec.WebArchive;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.extension.ExtendWith;
import run.ratchet.ri.cdi.RecurringMethodInvoker;
import run.ratchet.tck.store.StatementHintAudit;
import run.ratchet.testsuite.app.TestJobService;
import run.ratchet.testsuite.infra.JdbcContainerExtension;
import run.ratchet.testsuite.util.RatchetArchiveBuilder;

/** Checks the SQL that reaches MariaDB through the server's persistence context. */
@ExtendWith(ArquillianExtension.class)
@RunAsClient
@EnabledIfSystemProperty(named = "ratchet.test.db.type", matches = "mysql")
class MariadbStatementHintIT {
  private static final String DEPLOYMENT = "mariadb-statement-hint";

  // @Recurring stores the invoker as the target and the bean and method as its first two arguments.
  private static final String JOB_FILTER =
      """
      WHERE target_class = ? AND method_name = 'invoke'
        AND JSON_VALUE(payload, '$.args[0]') = ?
      """;

  @ArquillianResource private Deployer deployer;

  @Deployment(name = DEPLOYMENT, managed = false, testable = false)
  public static WebArchive createDeployment() {
    String dbType = System.getProperty("ratchet.test.db.type", "mysql");
    String profile = System.getProperty("testsuite.profile", "wildfly-managed");

    return RatchetArchiveBuilder.create()
        .addRatchetDependencies(profile, dbType)
        .addClasses(MariadbHintJobs.class, TestJobService.class)
        .addStoreInfrastructure()
        .addBeansXml()
        .build();
  }

  @Test
  void managedStoreWritesCarryTheSnapshotIsolationHint() throws Exception {
    var config = JdbcContainerExtension.getConfig();
    try (var root = DriverManager.getConnection(config.url(), "root", config.password());
        var admin = root.createStatement()) {
      requireSnapshotIsolationVariable(admin);
      try {
        recordDeployment(root, admin);
        checkStatements(root, config.username());
      } finally {
        deleteJobs(root);
      }
    }
  }

  private static void requireSnapshotIsolationVariable(Statement admin) throws SQLException {
    if (System.getProperty(JdbcContainerExtension.MYSQL_IMAGE, "").startsWith("mariadb:")) {
      try (var rows = admin.executeQuery("SELECT VERSION()")) {
        rows.next();
        String version = rows.getString(1);
        assertTrue(version.contains("MariaDB"), "Expected MariaDB but connected to " + version);
      }
    }
    try (var rows = admin.executeQuery("SHOW GLOBAL VARIABLES LIKE 'innodb_snapshot_isolation'")) {
      assumeTrue(
          rows.next(), "Ratchet adds the hint only when the server has innodb_snapshot_isolation");
    }
  }

  private void recordDeployment(Connection root, Statement admin) throws Exception {
    String output;
    int enabled;
    try (var rows = admin.executeQuery("SELECT @@GLOBAL.log_output, @@GLOBAL.general_log")) {
      rows.next();
      output = rows.getString(1);
      enabled = rows.getInt(2);
    }
    try {
      admin.execute("SET GLOBAL log_output = 'TABLE'");
      admin.execute("TRUNCATE TABLE mysql.general_log");
      admin.execute("SET GLOBAL general_log = 1");
      runDeployment(root);
    } finally {
      try {
        admin.execute("SET GLOBAL general_log = 0");
      } finally {
        try (var restore =
            root.prepareStatement("SET GLOBAL log_output = ?, GLOBAL general_log = ?")) {
          restore.setString(1, output);
          restore.setInt(2, enabled);
          restore.execute();
        }
      }
    }
  }

  private void runDeployment(Connection root) throws SQLException, InterruptedException {
    deployer.deploy(DEPLOYMENT);
    boolean undeployed = false;
    try {
      awaitJobs(root);
      deployer.undeploy(DEPLOYMENT);
      undeployed = true;
    } finally {
      if (!undeployed) {
        deployer.undeploy(DEPLOYMENT);
      }
    }
  }

  private static void bindJobFilter(PreparedStatement statement) throws SQLException {
    statement.setString(1, RecurringMethodInvoker.class.getName());
    statement.setString(2, MariadbHintJobs.class.getName());
  }

  private static void awaitJobs(Connection root) throws SQLException, InterruptedException {
    String sql =
        """
        SELECT SUM(JSON_VALUE(payload, '$.args[1]') = 'succeed' AND terminal_status = 'SUCCEEDED'),
               SUM(JSON_VALUE(payload, '$.args[1]') = 'fail' AND terminal_status = 'FAILED')
        FROM scheduler_job
        """
            + JOB_FILTER;
    try (var query = root.prepareStatement(sql)) {
      bindJobFilter(query);
      long deadline = System.nanoTime() + Duration.ofSeconds(90).toNanos();
      int succeeded;
      int failed;
      do {
        try (var rows = query.executeQuery()) {
          rows.next();
          succeeded = rows.getInt(1);
          failed = rows.getInt(2);
        }
        if (succeeded >= 2 && failed >= 1) {
          return;
        }
        Thread.sleep(250);
      } while (System.nanoTime() < deadline);
      fail("Timed out waiting for recurring jobs. Succeeded " + succeeded + ", failed " + failed);
    }
  }

  private static void checkStatements(Connection root, String username) throws SQLException {
    String logSql =
        """
        SELECT CONVERT(argument USING utf8mb4)
        FROM mysql.general_log
        WHERE command_type IN ('Query', 'Execute') AND user_host LIKE ?
        ORDER BY event_time
        """;
    var offenders = new ArrayList<String>();
    var missing =
        new TreeSet<>(
            List.of(
                "scheduler_job",
                "scheduler_job_queue",
                "scheduler_recurring_job",
                "scheduler_node"));
    try (var query = root.prepareStatement(logSql)) {
      query.setString(1, username + "[" + username + "]%");
      try (var rows = query.executeQuery()) {
        while (rows.next()) {
          String sql = rows.getString(1);
          String lower = sql.toLowerCase(Locale.ROOT);
          if (!lower.contains("scheduler_") && !lower.contains("ratchet_")) {
            continue;
          }
          switch (StatementHintAudit.classify(sql)) {
            case HINTED -> StatementHintAudit.hintedWriteTable(sql).ifPresent(missing::remove);
            case UNHINTED_WRITE -> offenders.add(sql.substring(0, Math.min(300, sql.length())));
            case PLAIN_READ, IGNORED -> {}
          }
        }
      }
    }
    assertAll(
        () ->
            assertTrue(offenders.isEmpty(), () -> "Unhinted SQL\n" + String.join("\n", offenders)),
        () -> assertTrue(missing.isEmpty(), () -> "Missing hinted writes to " + missing));
  }

  private static void deleteJobs(Connection root) throws SQLException {
    // All foreign keys to scheduler_job cascade, including queue, execution and log rows.
    // Tags and reservations can belong to either a job or a master and have no foreign key.
    for (String sql :
        List.of(
            """
            DELETE t, b, k, e, w
            FROM scheduler_job j
            LEFT JOIN scheduler_job_tag t ON t.job_id = j.job_id
            LEFT JOIN scheduler_business_key_reservation b
              ON b.owner_job_id = j.job_id AND b.owner_table = 'QUEUE'
            LEFT JOIN scheduler_idempotency_key k ON k.original_job_id = j.job_id
            LEFT JOIN scheduler_event_outbox e ON e.job_id = j.job_id
            LEFT JOIN scheduler_resource_waiter w ON w.job_id = j.job_id
            """,
            "DELETE FROM scheduler_job",
            """
            DELETE t, b
            FROM scheduler_recurring_job r
            LEFT JOIN scheduler_job_tag t ON t.job_id = r.id
            LEFT JOIN scheduler_business_key_reservation b
              ON b.owner_job_id = r.id AND b.owner_table = 'RECURRING'
            """,
            "DELETE FROM scheduler_recurring_job")) {
      try (var delete = root.prepareStatement(sql + " " + JOB_FILTER)) {
        bindJobFilter(delete);
        delete.executeUpdate();
      }
    }
  }
}
