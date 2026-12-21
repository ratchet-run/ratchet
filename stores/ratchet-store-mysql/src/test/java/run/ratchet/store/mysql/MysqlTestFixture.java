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
package run.ratchet.store.mysql;

import jakarta.persistence.EntityManager;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Map;
import org.hibernate.SessionFactory;
import org.junit.jupiter.api.Assertions;
import org.testcontainers.containers.JdbcDatabaseContainer;
import org.testcontainers.mariadb.MariaDBContainer;
import org.testcontainers.mysql.MySQLContainer;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.exception.RatchetOptimisticLockException;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.sql.api.SqlJobStore;
import run.ratchet.tck.store.JpaContainerFixture;

/** Shared Testcontainers + Hibernate fixture for MySQL TCK tests. */
public class MysqlTestFixture extends JpaContainerFixture {

  private static final String ISOLATION_SQL =
      """
      SHOW SESSION VARIABLES WHERE Variable_name IN ('transaction_isolation', 'tx_isolation')
      """;

  private static final String IMAGE = System.getProperty("ratchet.mysql.test.image", "mysql:8.0");

  /** Whether the tests run on MariaDB, with the driver that MariaDB users need. */
  static final boolean MARIADB = IMAGE.startsWith("mariadb:");

  private static final JdbcDatabaseContainer<?> CONTAINER = newContainer();

  static {
    CONTAINER.start();
  }

  @SuppressWarnings("resource")
  private static JdbcDatabaseContainer<?> newContainer() {
    JdbcDatabaseContainer<?> container =
        MARIADB ? new MariaDBContainer(IMAGE) : new MySQLContainer(IMAGE);
    String serverArgs = System.getProperty("ratchet.mysql.test.serverArgs", "");
    if (!serverArgs.isBlank()) {
      container.withCommand(serverArgs.strip().split("\\s+"));
    }
    return container
        .withDatabaseName("ratchet_test")
        .withUsername("ratchet")
        .withPassword("ratchet")
        // Force the JDBC driver to treat DATETIME columns as UTC. Testcontainers' MySQL
        // defaults to server TZ = UTC, but without this URL param the driver interprets the
        // stored string as JVM-local time, shifting round-tripped Instants by the JVM's offset
        // from UTC. mysql-connector-j >=8.0.23 honors `connectionTimeZone`; older pre-8.0.23
        // drivers use `serverTimezone` — we set both for safety. MariaDB's driver converts only
        // with `preserveInstants`, which is the default in mysql-connector-j.
        .withUrlParam("connectionTimeZone", "UTC")
        .withUrlParam("serverTimezone", "UTC")
        .withUrlParam("preserveInstants", "true")
        .withInitScript("ddl/mysql-schema.sql")
        .withReuse(true);
  }

  static Object sessionIsolation(EntityManager em) {
    var rows = em.createNativeQuery(ISOLATION_SQL).getResultList();
    return ((Object[]) rows.get(0))[1];
  }

  static boolean snapshotHint() {
    return Boolean.parseBoolean(System.getProperty("ratchet.mysql.test.snapshotHint", "true"));
  }

  static String jdbcUrl() {
    return CONTAINER.getJdbcUrl();
  }

  static String username() {
    return CONTAINER.getUsername();
  }

  static String password() {
    return CONTAINER.getPassword();
  }

  /** Runs a transaction at repeatable read and restores the same connection afterwards. */
  public void runAtSnapshotIsolation(Runnable work) {
    try (var connection = openConnection()) {
      int previous = connection.getTransactionIsolation();
      connection.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
      try (var session =
          currentEntityManager()
              .getEntityManagerFactory()
              .unwrap(SessionFactory.class)
              .withOptions()
              .connection(connection)
              .openSession()) {
        runInTransaction(session, work);
      } finally {
        connection.setTransactionIsolation(previous);
      }
    } catch (SQLException e) {
      throw new IllegalStateException("Could not run snapshot transaction", e);
    }
  }

  @Override
  public boolean isStaleWriteException(Throwable t) {
    for (Throwable c = t; c != null; c = c.getCause()) {
      if (c instanceof RatchetOptimisticLockException) {
        return true;
      }
    }
    return false;
  }

  @Override
  public void cleanupStore() {
    executeNativeSql("DELETE FROM scheduler_partition_set");
    // Order matters: delete children before parents, bkres before queue, queue before job.
    executeNativeSql("DELETE FROM scheduler_idempotency_key");
    executeNativeSql("DELETE FROM scheduler_business_key_reservation");
    executeNativeSql("DELETE FROM scheduler_job_queue");
    executeNativeSql("DELETE FROM scheduler_job_tag");
    executeNativeSql("DELETE FROM scheduler_job_log");
    executeNativeSql("DELETE FROM scheduler_job_execution");
    executeNativeSql("DELETE FROM scheduler_resource_waiter");
    executeNativeSql("DELETE FROM scheduler_resource_permit");
    executeNativeSql("DELETE FROM scheduler_workflow_condition");
    executeNativeSql("DELETE FROM scheduler_batch_metrics");
    executeNativeSql("DELETE FROM scheduler_job_archive");
    executeNativeSql("DELETE FROM scheduler_job_properties");
    executeNativeSql("DELETE FROM scheduler_job_extension_state");
    executeNativeSql("DELETE FROM scheduler_event_outbox");
    executeNativeSql("DELETE FROM scheduler_job");
    executeNativeSql("DELETE FROM scheduler_recurring_job_archive");
    executeNativeSql("DELETE FROM scheduler_recurring_job");
    executeNativeSql("DELETE FROM scheduler_batch");
    executeNativeSql("DELETE FROM scheduler_resource_limit");
    executeNativeSql("DELETE FROM scheduler_lock");
    executeNativeSql("DELETE FROM scheduler_node");
  }

  @Override
  protected JdbcDatabaseContainer<?> container() {
    return CONTAINER;
  }

  @Override
  protected Map<String, Object> jpaProperties() {
    // Exercise MySQL's default isolation. The test-only override runs the same contracts at
    // READ COMMITTED too, without requiring either setting from library users.
    var properties =
        new HashMap<String, Object>(
            Map.of(
                "hibernate.hbm2ddl.auto", "none",
                "hibernate.show_sql", "false",
                "hibernate.format_sql", "false",
                "hibernate.connection.provider_disables_autocommit", "false",
                "hibernate.connection.isolation",
                    System.getProperty("ratchet.mysql.test.isolation", "4")));
    properties.putAll(uuidSettings());
    return properties;
  }

  /** Hibernate uses MariaDB's own UUID type unless it is told to bind the binary columns. */
  static Map<String, Object> uuidSettings() {
    return MARIADB ? Map.of("hibernate.type.preferred_uuid_jdbc_type", "BINARY") : Map.of();
  }

  @Override
  protected String persistenceUnitName() {
    return "ratchet-mysql-tck";
  }

  @Override
  protected JobStore createStore(EntityManager em, MetricsCollector metrics) {
    RatchetOptions options =
        RatchetOptions.defaults().toBuilder()
            .store(s -> s.mariadbSnapshotIsolationHint(snapshotHint()))
            .build();
    SqlJobStore store = MysqlJobStoreFactory.create(em, options, metrics);
    String expected =
        "2".equals(System.getProperty("ratchet.mysql.test.isolation", "4"))
            ? "READ-COMMITTED"
            : "REPEATABLE-READ";
    Assertions.assertEquals(expected, sessionIsolation(em));
    return store;
  }
}
