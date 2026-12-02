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
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import jakarta.persistence.CollectionTable;
import jakarta.persistence.Column;
import jakarta.persistence.ElementCollection;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.Persistence;
import jakarta.persistence.Table;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import org.hibernate.Session;
import org.hibernate.cfg.AvailableSettings;
import org.hibernate.query.NativeQuery;
import org.junit.jupiter.api.Test;
import run.ratchet.api.RatchetOptions;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.store.entity.NodeEntity;
import run.ratchet.store.internal.NativeQueries;

class MysqlNativeQuerySpacesTest {
  private final MysqlTestFixture fixture = new MysqlTestFixture();

  @Test
  void nativeWriteLeavesUnrelatedChangesPendingAndNativeReadFlushesRatchetChanges()
      throws SQLException {
    fixture.cleanupStore();
    executeSql("CREATE TABLE test_application_record (id INT PRIMARY KEY)");
    var properties = new HashMap<String, Object>(fixture.jpaProperties());
    properties.put("jakarta.persistence.jdbc.url", MysqlTestFixture.jdbcUrl());
    properties.put("jakarta.persistence.jdbc.user", MysqlTestFixture.username());
    properties.put("jakarta.persistence.jdbc.password", MysqlTestFixture.password());
    properties.put(AvailableSettings.LOADED_CLASSES, List.of(ApplicationRecord.class));

    try (var emf = Persistence.createEntityManagerFactory("ratchet-mysql-tck", properties);
        var em = emf.createEntityManager();
        var observer = fixture.openConnection()) {
      var store =
          new MysqlJobStoreImpl(() -> em, mock(MetricsCollector.class), RatchetOptions.defaults());
      store.checkIsolationLevel();

      var tx = em.getTransaction();
      try {
        tx.begin();
        var jobId = store.create(fixture.newPendingJob()).getId();
        tx.commit();

        tx.begin();
        var record = new ApplicationRecord();
        record.id = 1;
        em.persist(record);
        store.putProperty(jobId, "test", "value");
        // The writer's own connection would see an early INSERT despite transaction isolation.
        assertEquals(
            0, em.unwrap(Session.class).doReturningWork(MysqlNativeQuerySpacesTest::countRecords));
        assertEquals(0, countRecords(observer));
        tx.commit();
        assertEquals(1, countRecords(observer));

        tx.begin();
        var node = new NodeEntity();
        node.setId("native-spaces-node");
        node.setStartedAt(Instant.now());
        node.setLastHeartbeat(node.getStartedAt());
        em.persist(node);
        assertEquals(List.of(node), store.findAllNodes(10));
        tx.commit();
      } finally {
        if (tx.isActive()) tx.rollback();
      }
    } finally {
      executeSql("DROP TABLE test_application_record");
      fixture.cleanupStore();
    }
  }

  @Test
  void usesRenderedSpacesForQualifiedNativeTablesAndCollectionMappings() {
    var properties = new HashMap<String, Object>(fixture.jpaProperties());
    properties.put("jakarta.persistence.jdbc.url", MysqlTestFixture.jdbcUrl());
    properties.put("jakarta.persistence.jdbc.user", MysqlTestFixture.username());
    properties.put("jakarta.persistence.jdbc.password", MysqlTestFixture.password());
    properties.put(
        AvailableSettings.LOADED_CLASSES,
        List.of(ApplicationRecord.class, QualifiedStateMapping.class));

    try (var emf = Persistence.createEntityManagerFactory("ratchet-mysql-tck", properties);
        var em = emf.createEntityManager()) {
      var query = NativeQueries.create(em, "SELECT 1 FROM scheduler_job_extension_state");
      var spaces = query.unwrap(NativeQuery.class).getSynchronizedQuerySpaces();
      assertTrue(spaces.contains("ratchet_test.scheduler_job_extension_state"), spaces::toString);
      assertTrue(spaces.contains("ratchet_test.scheduler_job_tag"), spaces::toString);
      assertTrue(spaces.contains("scheduler_partition_set"), spaces::toString);
      assertFalse(spaces.contains("test_application_record"), spaces::toString);
    }
  }

  private void executeSql(String sql) throws SQLException {
    try (var connection = fixture.openConnection();
        var statement = connection.createStatement()) {
      statement.executeUpdate(sql);
    }
  }

  private static int countRecords(Connection connection) throws SQLException {
    try (var statement = connection.createStatement();
        var rows = statement.executeQuery("SELECT COUNT(*) FROM test_application_record")) {
      rows.next();
      return rows.getInt(1);
    }
  }

  @Entity
  @Table(name = "test_application_record")
  static class ApplicationRecord {
    @Id int id;
  }

  // No production JPA entity maps the state table. This models a shared unit adding its own
  // mapping.
  @Entity
  @Table(name = "scheduler_job_extension_state", catalog = "ratchet_test")
  static class QualifiedStateMapping {
    @Id
    @Column(name = "job_id")
    int id;

    @ElementCollection
    @CollectionTable(
        name = "scheduler_job_tag",
        catalog = "ratchet_test",
        joinColumns = @JoinColumn(name = "job_id"))
    @Column(name = "tag")
    List<String> tags;
  }
}
