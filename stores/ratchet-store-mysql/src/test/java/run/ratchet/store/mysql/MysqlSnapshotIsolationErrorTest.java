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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.Mockito.mock;

import jakarta.persistence.EntityManager;
import jakarta.persistence.EntityManagerFactory;
import jakarta.persistence.Persistence;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.UUID;
import org.hibernate.resource.jdbc.spi.StatementInspector;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.JobStatus;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.RecurringMisfirePolicy;
import run.ratchet.api.RecurringOverlapPolicy;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.store.id.UuidV7Factory;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.mysql.converter.UuidByteArrayConverter;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.store.sql.api.SqlJobStore;

class MysqlSnapshotIsolationErrorTest {
  private final UUID id = UuidV7Factory.create();
  private final List<String> statements = new ArrayList<>();

  private MysqlTestFixture fixture;
  private EntityManager em1;
  private EntityManager em2;
  private SqlJobStore store1;
  private SqlJobStore store2;

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void resumeAfterConcurrentPause(boolean hint) {
    runScenario(hint, false, () -> resumeJob(hint));
  }

  @Test
  void resumeWithSqlCommentsKeepsTheHint() {
    runScenario(true, true, () -> resumeJob(true));
    String write =
        statements.stream()
            .filter(sql -> sql.contains("UPDATE scheduler_job_queue"))
            .findFirst()
            .orElseThrow();
    int hint = write.indexOf(MysqlSnapshotIsolation.HINT);
    assertTrue(hint >= 0, write);
    int update = write.lastIndexOf("UPDATE scheduler_job_queue");
    assertTrue(hint < update, write);
    String prefix = write.substring(0, update).stripTrailing();
    assertTrue(prefix.endsWith(MysqlSnapshotIsolation.HINT.stripTrailing()), write);
  }

  private void resumeJob(boolean hint) {
    var job = fixture.newPendingJob();
    job.setId(id);
    em2.getTransaction().begin();
    store2.create(job);
    em2.getTransaction().commit();

    em1.getTransaction().begin();
    assertEquals(JobStatus.PENDING, store1.findById(id).orElseThrow().getStatus());
    em2.getTransaction().begin();
    assertTrue(store2.transitionToPaused(id, JobStatus.PENDING));
    em2.getTransaction().commit();

    statements.clear();
    if (hint) {
      assertTrue(store1.transitionFromPaused(id, JobStatus.PENDING));
      em1.getTransaction().commit();
    } else {
      assertSnapshotFailure(em1, () -> store1.transitionFromPaused(id, JobStatus.PENDING));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void updateRecurringAfterConcurrentPause(boolean hint) {
    runScenario(
        hint,
        false,
        () -> {
          var original = pauseAfterRead();
          var tags = List.of("changed");
          if (hint) {
            assertTrue(store1.updateRecurring(id, original, tags));
            em1.getTransaction().commit();
            assertTrue(store2.getRecurring(id).orElseThrow().paused());
          } else {
            assertSnapshotFailure(em1, () -> store1.updateRecurring(id, original, tags));
          }
        });
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void replaceRecurringTagsAfterConcurrentPause(boolean hint) {
    runScenario(
        hint,
        false,
        () -> {
          var original = pauseAfterRead();
          var tags = List.of("changed");
          if (hint) {
            assertTrue(store1.replaceRecurringTags(original, tags).orElseThrow().paused());
            em1.getTransaction().commit();
          } else {
            assertSnapshotFailure(em1, () -> store1.replaceRecurringTags(original, tags));
          }
        });
  }

  private RecurringJobDefinition pauseAfterRead() {
    em2.getTransaction().begin();
    store2.createRecurring(definition(), List.of());
    em2.getTransaction().commit();

    em1.getTransaction().begin();
    var original = store1.getRecurring(id).orElseThrow();
    assertFalse(original.paused());
    em2.getTransaction().begin();
    assertTrue(store2.pauseRecurring(id));
    em2.getTransaction().commit();
    return original;
  }

  private RecurringJobDefinition definition() {
    return new RecurringJobDefinition(
        id,
        "0 * * * * ?",
        "UTC",
        Instant.now().plusSeconds(60),
        false,
        null,
        2,
        0,
        BackoffPolicy.NONE,
        0,
        0,
        fixture.newPendingJob().getPayload(),
        null,
        null,
        null,
        null,
        null,
        Instant.now(),
        null,
        false,
        RecurringMisfirePolicy.defaults(),
        RecurringOverlapPolicy.SKIP);
  }

  private static void assertSnapshotFailure(EntityManager em, Executable operation) {
    var failure = assertThrows(RatchetTransientStoreException.class, operation);
    assertTrue(em.getTransaction().getRollbackOnly());
    for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
      if (cause instanceof SQLException sql && sql.getErrorCode() == 1020) {
        return;
      }
    }
    throw new AssertionError("Expected MariaDB error 1020", failure);
  }

  private void runScenario(boolean hint, boolean comments, Runnable scenario) {
    assumeTrue(MysqlTestFixture.MARIADB);
    fixture = new MysqlTestFixture();
    try (var emf = factory(comments);
        var reader = emf.createEntityManager();
        var writer = emf.createEntityManager()) {
      em1 = reader;
      em2 = writer;
      List<?> rows =
          em1.createNativeQuery("SHOW GLOBAL VARIABLES LIKE 'innodb_snapshot_isolation'")
              .getResultList();
      assumeFalse(rows.isEmpty(), "this MariaDB version has no innodb_snapshot_isolation");
      var value = ((Object[]) rows.get(0))[1].toString();
      assumeTrue("ON".equalsIgnoreCase(value) || "1".equals(value));
      try {
        var defaults = RatchetOptions.defaults();
        var options =
            hint
                ? defaults
                : defaults.toBuilder().store(s -> s.mariadbSnapshotIsolationHint(false)).build();
        store1 = MysqlJobStoreFactory.create(em1, options, mock(MetricsCollector.class));
        store2 = MysqlJobStoreFactory.create(em2, defaults, mock(MetricsCollector.class));
        scenario.run();
      } finally {
        NativeQueries.prefixStatements(em1, "");
        NativeQueries.prefixStatements(em2, "");
        rollback(em1);
        rollback(em2);
        cleanup(em2);
      }
    }
  }

  private static void rollback(EntityManager em) {
    if (em.getTransaction().isActive()) {
      em.getTransaction().rollback();
    }
  }

  private void cleanup(EntityManager em) {
    em.getTransaction().begin();
    try {
      for (String sql :
          List.of(
              "DELETE FROM scheduler_idempotency_key WHERE original_job_id = ?",
              "DELETE FROM scheduler_job_queue WHERE job_id = ?",
              "DELETE FROM scheduler_job_tag WHERE job_id = ?",
              "DELETE FROM scheduler_job WHERE job_id = ?",
              "DELETE FROM scheduler_recurring_job WHERE id = ?")) {
        em.createNativeQuery(sql)
            .setParameter(1, UuidByteArrayConverter.toBytes(id))
            .executeUpdate();
      }
      em.getTransaction().commit();
    } finally {
      rollback(em);
    }
  }

  private EntityManagerFactory factory(boolean comments) {
    var properties = new HashMap<String, Object>(fixture.jpaProperties());
    properties.put("jakarta.persistence.jdbc.url", MysqlTestFixture.jdbcUrl());
    properties.put("jakarta.persistence.jdbc.user", MysqlTestFixture.username());
    properties.put("jakarta.persistence.jdbc.password", MysqlTestFixture.password());
    properties.put(
        "hibernate.connection.isolation", String.valueOf(Connection.TRANSACTION_REPEATABLE_READ));
    if (comments) {
      properties.put("hibernate.use_sql_comments", true);
      properties.put(
          "hibernate.session_factory.statement_inspector",
          (StatementInspector)
              sql -> {
                statements.add(sql);
                return sql;
              });
    }
    return Persistence.createEntityManagerFactory("ratchet-mysql-tck", properties);
  }
}
