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
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.Mockito.mock;

import jakarta.persistence.EntityManager;
import jakarta.persistence.EntityManagerFactory;
import jakarta.persistence.Persistence;
import java.util.HashMap;
import org.hibernate.query.NativeQuery;
import org.junit.jupiter.api.Test;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.RatchetOptions.IsolationCheckMode;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.store.internal.NativeQueries;

class MysqlSnapshotIsolationHintTest {
  private static final String SNAPSHOT_SQL = "SELECT @@session.innodb_snapshot_isolation";

  @Test
  void onlyRatchetStatementsOverrideSnapshotIsolation() {
    assumeTrue(MysqlTestFixture.MARIADB);
    try (var emf = factory();
        var em = emf.createEntityManager()) {
      assumeTrue(hasSnapshotVariable(em), "this MariaDB version has no innodb_snapshot_isolation");
      try {
        Object serverValue = em.createNativeQuery(SNAPSHOT_SQL).getSingleResult();
        var defaults = RatchetOptions.defaults();
        createStore(em, defaults);
        assertEquals(0, snapshotValue(em));
        assertEquals(serverValue, em.createNativeQuery(SNAPSHOT_SQL).getSingleResult());

        createStore(
            em, defaults.toBuilder().store(s -> s.mariadbSnapshotIsolationHint(false)).build());
        var unhinted = NativeQueries.create(em, SNAPSHOT_SQL);
        assertEquals(SNAPSHOT_SQL, unhinted.unwrap(NativeQuery.class).getQueryString());
        assertEquals(serverValue, unhinted.getSingleResult());

        createStore(
            em,
            defaults.toBuilder()
                .store(s -> s.isolationCheckMode(IsolationCheckMode.DISABLE))
                .build());
        assertEquals(0, snapshotValue(em));
      } finally {
        NativeQueries.prefixStatements(em, "");
      }
    }
  }

  @Test
  void mysqlLeavesSqlUnchangedForBothManagers() {
    assumeFalse(MysqlTestFixture.MARIADB);
    assertSqlUnchanged();
  }

  @Test
  void mariadbWithoutTheVariableLeavesSqlUnchanged() {
    assumeTrue(MysqlTestFixture.MARIADB);
    try (var emf = factory();
        var em = emf.createEntityManager()) {
      assumeFalse(hasSnapshotVariable(em), "this MariaDB version has innodb_snapshot_isolation");
    }
    assertSqlUnchanged();
  }

  private static void assertSqlUnchanged() {
    try (var emf = factory();
        var em = emf.createEntityManager();
        var other = emf.createEntityManager()) {
      try {
        createStore(em, RatchetOptions.defaults());
        assertUnchanged(em);
        assertUnchanged(other);
      } finally {
        NativeQueries.prefixStatements(em, "");
      }
    }
  }

  private static boolean hasSnapshotVariable(EntityManager em) {
    return !em.createNativeQuery("SHOW SESSION VARIABLES LIKE 'innodb_snapshot_isolation'")
        .getResultList()
        .isEmpty();
  }

  private static void assertUnchanged(EntityManager em) {
    String sql = "SELECT 1";
    var query = NativeQueries.create(em, sql);
    assertEquals(sql, query.unwrap(NativeQuery.class).getQueryString());
    assertEquals(1, ((Number) query.getSingleResult()).intValue());
  }

  private static int snapshotValue(EntityManager em) {
    var query = NativeQueries.create(em, SNAPSHOT_SQL);
    assertEquals(
        MysqlSnapshotIsolation.HINT + SNAPSHOT_SQL,
        query.unwrap(NativeQuery.class).getQueryString());
    return ((Number) query.getSingleResult()).intValue();
  }

  private static void createStore(EntityManager em, RatchetOptions options) {
    MysqlJobStoreFactory.create(em, options, mock(MetricsCollector.class));
  }

  private static EntityManagerFactory factory() {
    var properties = new HashMap<String, Object>(new MysqlTestFixture().jpaProperties());
    properties.put("jakarta.persistence.jdbc.url", MysqlTestFixture.jdbcUrl());
    properties.put("jakarta.persistence.jdbc.user", MysqlTestFixture.username());
    properties.put("jakarta.persistence.jdbc.password", MysqlTestFixture.password());
    return Persistence.createEntityManagerFactory("ratchet-mysql-tck", properties);
  }
}
