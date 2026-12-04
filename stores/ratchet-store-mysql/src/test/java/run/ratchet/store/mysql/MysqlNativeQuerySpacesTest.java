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

import jakarta.persistence.Cacheable;
import jakarta.persistence.CollectionTable;
import jakarta.persistence.Column;
import jakarta.persistence.ElementCollection;
import jakarta.persistence.Embeddable;
import jakarta.persistence.EmbeddedId;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.Persistence;
import jakarta.persistence.SharedCacheMode;
import jakarta.persistence.Table;
import java.io.Serial;
import java.io.Serializable;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.hibernate.Session;
import org.hibernate.SessionFactory;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.annotations.Subselect;
import org.hibernate.boot.spi.SessionFactoryOptions;
import org.hibernate.cache.cfg.spi.DomainDataRegionBuildingContext;
import org.hibernate.cache.cfg.spi.DomainDataRegionConfig;
import org.hibernate.cache.spi.DomainDataRegion;
import org.hibernate.cache.spi.support.DomainDataRegionImpl;
import org.hibernate.cache.spi.support.DomainDataStorageAccess;
import org.hibernate.cache.spi.support.RegionFactoryTemplate;
import org.hibernate.cache.spi.support.StorageAccess;
import org.hibernate.cfg.AvailableSettings;
import org.hibernate.engine.spi.SessionFactoryImplementor;
import org.hibernate.engine.spi.SharedSessionContractImplementor;
import org.hibernate.query.NativeQuery;
import org.hibernate.type.SqlTypes;
import org.junit.jupiter.api.Test;
import run.ratchet.api.RatchetOptions;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.store.entity.NodeEntity;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.spi.JobStateStore.StateWriteResult;
import run.ratchet.store.spi.JobStateStore.VersionedState;

class MysqlNativeQuerySpacesTest {
  private static final String CHECKPOINT = "ratchet.checkpoint";
  private final MysqlTestFixture fixture = new MysqlTestFixture();

  @Test
  void nativeWriteLeavesUnrelatedChangesPendingAndNativeReadFlushesRatchetChanges()
      throws SQLException {
    fixture.cleanupStore();
    executeSql("CREATE TABLE test_application_record (id INT PRIMARY KEY)");
    var properties = propertiesFor(ApplicationRecord.class);

    try (var emf = Persistence.createEntityManagerFactory("ratchet-mysql-tck", properties);
        var em = emf.createEntityManager();
        var observer = fixture.openConnection()) {
      var store =
          MysqlJobStoreFactory.create(em, RatchetOptions.defaults(), mock(MetricsCollector.class));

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
    var properties = propertiesFor(ApplicationRecord.class, QualifiedStateMapping.class);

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

  @Test
  void unrelatedSubselectKeepsRatchetSpaces() {
    var properties = propertiesFor(ApplicationProjection.class, QualifiedStateMapping.class);

    try (var emf = Persistence.createEntityManagerFactory("ratchet-mysql-tck", properties);
        var em = emf.createEntityManager()) {
      var query = NativeQueries.create(em, "SELECT 1 FROM scheduler_job_extension_state");
      var spaces = query.unwrap(NativeQuery.class).getSynchronizedQuerySpaces();
      assertTrue(spaces.contains("ratchet_test.scheduler_job_extension_state"), spaces::toString);
      assertTrue(spaces.contains("ratchet_test.scheduler_job_tag"), spaces::toString);
      assertTrue(spaces.contains("scheduler_partition_set"), spaces::toString);
    }
  }

  @Test
  void excludesSameNamedEntityAndCollectionTablesInAnotherCatalog() {
    var properties = propertiesFor(QualifiedStateMapping.class, ReportingStateMapping.class);

    try (var emf = Persistence.createEntityManagerFactory("ratchet-mysql-tck", properties);
        var em = emf.createEntityManager()) {
      var query = NativeQueries.create(em, "SELECT 1 FROM scheduler_job_extension_state");
      var spaces = query.unwrap(NativeQuery.class).getSynchronizedQuerySpaces();
      assertTrue(spaces.contains("ratchet_test.scheduler_job_extension_state"), spaces::toString);
      assertTrue(spaces.contains("ratchet_test.scheduler_job_tag"), spaces::toString);
      assertFalse(spaces.contains("reporting.scheduler_job_extension_state"), spaces::toString);
      assertFalse(spaces.contains("`reporting.archive`.scheduler_job_tag"), spaces::toString);
    }
  }

  @Test
  void checkpointRefreshesQualifiedStateAndKeepsUnrelatedCacheWarm() throws SQLException {
    fixture.cleanupStore();
    executeSql("CREATE TABLE test_application_record (id INT PRIMARY KEY)");
    var properties = propertiesFor(ApplicationRecord.class, CachedCheckpoint.class);
    properties.put(AvailableSettings.JAKARTA_SHARED_CACHE_MODE, SharedCacheMode.ENABLE_SELECTIVE);
    properties.put(AvailableSettings.USE_SECOND_LEVEL_CACHE, true);
    properties.put(AvailableSettings.CACHE_REGION_FACTORY, LocalCache.class.getName());
    properties.put(AvailableSettings.GENERATE_STATISTICS, true);

    try (var emf = Persistence.createEntityManagerFactory("ratchet-mysql-tck", properties);
        var writer = emf.createEntityManager()) {
      var store =
          MysqlJobStoreFactory.create(
              writer, RatchetOptions.defaults(), mock(MetricsCollector.class));
      var tx = writer.getTransaction();
      try {
        tx.begin();
        var id = store.create(fixture.newPendingJob()).getId();
        assertTrue(store.tryPickUpJob(id, "checkpoint-cache-node"));
        long claim = store.currentClaim(id).orElseThrow().claimSeq();
        assertEquals(
            StateWriteResult.UPDATED,
            store.writeClaimState(id, CHECKPOINT, "old-state", claim, null));
        var witness = new ApplicationRecord();
        witness.id = 1;
        writer.persist(witness);
        tx.commit();

        var key = new CheckpointId(id, CHECKPOINT);
        var statistics = emf.unwrap(SessionFactory.class).getStatistics();
        try (var reader = emf.createEntityManager()) {
          assertEquals("old-state", reader.find(CachedCheckpoint.class, key).state);
          assertEquals(1, reader.find(ApplicationRecord.class, 1).id);
        }
        statistics.clear();
        try (var reader = emf.createEntityManager()) {
          assertEquals("old-state", reader.find(CachedCheckpoint.class, key).state);
          assertEquals(1, reader.find(ApplicationRecord.class, 1).id);
        }
        assertEquals(2, statistics.getSecondLevelCacheHitCount());
        assertEquals(0, statistics.getPrepareStatementCount());

        tx.begin();
        assertEquals(
            StateWriteResult.UPDATED, store.writeClaimState(id, CHECKPOINT, "new-state", claim, 0));
        tx.commit();
        assertEquals(
            new VersionedState("new-state", 1), store.getState(id, CHECKPOINT).orElseThrow());

        statistics.clear();
        try (var reader = emf.createEntityManager()) {
          assertEquals(1, reader.find(ApplicationRecord.class, 1).id);
          assertEquals(1, statistics.getSecondLevelCacheHitCount());
          assertEquals(0, statistics.getPrepareStatementCount());
          var checkpoint = reader.find(CachedCheckpoint.class, key);
          assertEquals(
              "new-state",
              checkpoint.state,
              () ->
                  "Fresh checkpoint after commit, SQL statements="
                      + statistics.getPrepareStatementCount()
                      + ", total L2 hits="
                      + statistics.getSecondLevelCacheHitCount());
          assertEquals(1, checkpoint.version);
          assertEquals(1, statistics.getSecondLevelCacheHitCount());
          assertEquals(1, statistics.getPrepareStatementCount());
        }
      } finally {
        if (tx.isActive()) tx.rollback();
      }
    } finally {
      executeSql("DROP TABLE test_application_record");
      fixture.cleanupStore();
    }
  }

  private Map<String, Object> propertiesFor(Class<?>... mappedClasses) {
    var properties = new HashMap<String, Object>(fixture.jpaProperties());
    properties.put("jakarta.persistence.jdbc.url", MysqlTestFixture.jdbcUrl());
    properties.put("jakarta.persistence.jdbc.user", MysqlTestFixture.username());
    properties.put("jakarta.persistence.jdbc.password", MysqlTestFixture.password());
    properties.put(AvailableSettings.LOADED_CLASSES, List.of(mappedClasses));
    return properties;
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
  @Cacheable
  @Table(name = "test_application_record")
  static class ApplicationRecord {
    @Id int id;
  }

  @Entity
  @Subselect("select a.id, a.id as first_copy, a.id as second_copy from test_application_record a")
  static class ApplicationProjection {
    @Id int id;

    @Column(name = "first_copy")
    int firstCopy;

    @Column(name = "second_copy")
    int secondCopy;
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

  @Entity
  @Table(name = "scheduler_job_extension_state", catalog = "reporting")
  static class ReportingStateMapping {
    @Id
    @Column(name = "job_id")
    int id;

    @ElementCollection
    @CollectionTable(
        name = "scheduler_job_tag",
        catalog = "`reporting.archive`",
        joinColumns = @JoinColumn(name = "job_id"))
    @Column(name = "tag")
    List<String> tags;
  }

  @Entity
  @Cacheable
  @Table(name = "scheduler_job_extension_state", catalog = "ratchet_test")
  static class CachedCheckpoint {
    @EmbeddedId CheckpointId id;
    String state;
    int version;
  }

  @Embeddable
  public static class CheckpointId implements Serializable {
    @Serial private static final long serialVersionUID = 1L;

    @JdbcTypeCode(SqlTypes.BINARY)
    @Column(name = "job_id")
    UUID jobId;

    String namespace;

    public CheckpointId() {}

    CheckpointId(UUID jobId, String namespace) {
      this.jobId = jobId;
      this.namespace = namespace;
    }

    @Override
    public boolean equals(Object other) {
      return other instanceof CheckpointId id
          && Objects.equals(jobId, id.jobId)
          && Objects.equals(namespace, id.namespace);
    }

    @Override
    public int hashCode() {
      return Objects.hash(jobId, namespace);
    }
  }

  /** Test-local storage for Hibernate's real region access, invalidation and statistics. */
  public static class LocalCache extends RegionFactoryTemplate {
    @Override
    protected void prepareForUse(SessionFactoryOptions options, Map<String, Object> config) {}

    @Override
    protected void releaseFromUse() {}

    @Override
    public DomainDataRegion buildDomainDataRegion(
        DomainDataRegionConfig config, DomainDataRegionBuildingContext context) {
      return new DomainDataRegionImpl(config, this, new Storage(), null, context);
    }

    @Override
    protected StorageAccess createQueryResultsRegionStorageAccess(
        String name, SessionFactoryImplementor factory) {
      return new Storage();
    }

    @Override
    protected StorageAccess createTimestampsRegionStorageAccess(
        String name, SessionFactoryImplementor factory) {
      return new Storage();
    }
  }

  private static class Storage implements DomainDataStorageAccess {
    private final Map<Object, Object> values = new ConcurrentHashMap<>();

    @Override
    public Object getFromCache(Object key, SharedSessionContractImplementor session) {
      return values.get(key);
    }

    @Override
    public void putIntoCache(Object key, Object value, SharedSessionContractImplementor session) {
      values.put(key, value);
    }

    @Override
    public boolean contains(Object key) {
      return values.containsKey(key);
    }

    @Override
    public void evictData() {
      values.clear();
    }

    @Override
    public void evictData(Object key) {
      values.remove(key);
    }

    @Override
    public void release() {
      values.clear();
    }
  }
}
