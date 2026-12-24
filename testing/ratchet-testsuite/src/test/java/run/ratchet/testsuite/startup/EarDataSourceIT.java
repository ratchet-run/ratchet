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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.jboss.arquillian.container.test.api.Deployer;
import org.jboss.arquillian.container.test.api.Deployment;
import org.jboss.arquillian.container.test.api.OperateOnDeployment;
import org.jboss.arquillian.container.test.api.RunAsClient;
import org.jboss.arquillian.junit5.ArquillianExtension;
import org.jboss.arquillian.test.api.ArquillianResource;
import org.jboss.shrinkwrap.api.spec.EnterpriseArchive;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.extension.ExtendWith;
import run.ratchet.testsuite.infra.JdbcContainerExtension;

@ExtendWith(ArquillianExtension.class)
@EnabledIfSystemProperty(
    named = "testsuite.profile",
    matches = "glassfish-managed|payara-managed|payara-ee11-managed")
@DisabledIfSystemProperty(named = "ratchet.test.db.type", matches = "mongodb")
@RunAsClient
class EarDataSourceIT {
  private static final String XML = "ear-application-xml";
  private static final String ANNOTATION = "ear-annotation";
  private static final String SERVER = "ear-server-pool";
  private static final StartupDeployment DESCRIPTOR_APP = new StartupDeployment(XML);
  private static final StartupDeployment ANNOTATED_APP = new StartupDeployment(ANNOTATION);
  private static final StartupDeployment SERVER_APP = new StartupDeployment(SERVER);

  @ArquillianResource private Deployer deployer;

  @Deployment(name = XML, managed = false, testable = false)
  public static EnterpriseArchive descriptor() throws Exception {
    return EarDataSource.APPLICATION_XML.archive(DESCRIPTOR_APP);
  }

  @Deployment(name = ANNOTATION, managed = false, testable = false)
  public static EnterpriseArchive annotation() throws Exception {
    return EarDataSource.ANNOTATION.archive(ANNOTATED_APP);
  }

  @Deployment(name = SERVER, managed = false, testable = false)
  public static EnterpriseArchive server() throws Exception {
    return EarDataSource.SERVER.archive(SERVER_APP);
  }

  @Test
  @DisabledIfSystemProperty(
      named = "testsuite.profile",
      matches = "glassfish-managed",
      disabledReason = "GlassFish 8 prepares the persistence unit before it binds this data source")
  @OperateOnDeployment(XML)
  void applicationXml() throws Exception {
    check(DESCRIPTOR_APP);
  }

  @Test
  @OperateOnDeployment(ANNOTATION)
  void dataSourceDefinition() throws Exception {
    check(ANNOTATED_APP);
  }

  @Test
  @OperateOnDeployment(SERVER)
  void serverPool() throws Exception {
    check(SERVER_APP);
  }

  private void check(StartupDeployment app) throws Exception {
    var config = JdbcContainerExtension.getConfig();
    Path home = Path.of(System.getProperty("testsuite.server.home"));
    Path log = home.resolve("glassfish/domains/domain1/logs/server.log");
    var rotatedBefore = rotatedLogs(log);
    long offset = Files.size(log);
    try (var db = DriverManager.getConnection(config.url(), config.username(), config.password())) {
      var before = sessions(db);
      assertAll(
          app.name(),
          () -> {
            try (var pool = app == SERVER_APP ? new ServerPool(home) : null) {
              if (pool != null) pool.create(config);
              UndeployRelease.check(
                  deployer,
                  app,
                  db,
                  connection ->
                      assertFalse(
                          newSessions(connection, before).isEmpty(),
                          "No pool session visible while running"));
            }
          },
          () ->
              await("EAR sessions to close")
                  .pollInSameThread()
                  .atMost(Duration.ofSeconds(15))
                  .untilAsserted(() -> assertEquals(Set.of(), newSessions(db, before))),
          () -> checkLog(log, rotatedBefore, offset));
    }
  }

  // A server renames server.log to server.log_<timestamp> when it rotates the file.
  private static List<Path> rotatedLogs(Path log) throws IOException {
    try (var files = Files.list(log.getParent())) {
      return files
          .filter(file -> file.getFileName().toString().startsWith("server.log_"))
          .sorted()
          .toList();
    }
  }

  private static void checkLog(Path log, List<Path> rotatedBefore, long offset) throws Exception {
    var written = new ByteArrayOutputStream();
    for (var file : rotatedLogs(log)) {
      if (!rotatedBefore.contains(file)) Files.copy(file, written);
    }
    Files.copy(log, written);
    assertTrue(written.size() > offset, "Server log did not grow during the test");
    new String(written.toByteArray(), (int) offset, written.size() - (int) offset, UTF_8)
        .lines()
        .filter(line -> line.contains("RAR8067"))
        .findFirst()
        .ifPresent(line -> fail(line));
  }

  private static Set<String> newSessions(Connection db, Set<String> before) throws SQLException {
    var current = sessions(db);
    current.removeAll(before);
    return current;
  }

  // Keep the observer open. A pre-existing session closing cannot hide a new one.
  private static Set<String> sessions(Connection db) throws SQLException {
    String sql =
        switch (JdbcContainerExtension.getConfig().dbType()) {
          case "mysql" ->
              """
              SELECT ID FROM information_schema.PROCESSLIST
              WHERE USER = SUBSTRING_INDEX(USER(), '@', 1)
              """;
          case "postgresql" ->
              """
              SELECT pid FROM pg_stat_activity
              WHERE usename = current_user AND datname = current_database()
              """;
          case "oracle" -> "SELECT sid || '/' || serial# FROM v$session WHERE username = USER";
          case "sqlserver" ->
              """
              SELECT CONCAT(session_id, '/', CONVERT(varchar(30), login_time, 126))
              FROM sys.dm_exec_sessions
              WHERE login_name = SUSER_SNAME() AND database_id = DB_ID()
              """;
          default -> throw new IllegalArgumentException("Expected a JDBC database");
        };
    var ids = new HashSet<String>();
    try (var statement = db.createStatement();
        var rows = statement.executeQuery(sql)) {
      while (rows.next()) ids.add(rows.getString(1));
    }
    return ids;
  }
}
