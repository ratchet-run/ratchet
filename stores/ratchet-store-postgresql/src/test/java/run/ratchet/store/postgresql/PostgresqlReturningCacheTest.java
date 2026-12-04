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
package run.ratchet.store.postgresql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import jakarta.persistence.Cacheable;
import jakarta.persistence.CollectionTable;
import jakarta.persistence.Column;
import jakarta.persistence.ElementCollection;
import jakarta.persistence.Entity;
import jakarta.persistence.EntityManager;
import jakarta.persistence.EntityManagerFactory;
import jakarta.persistence.Id;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.OptimisticLockException;
import jakarta.persistence.Persistence;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.hibernate.annotations.Cache;
import org.hibernate.annotations.CacheConcurrencyStrategy;
import org.hibernate.boot.spi.SessionFactoryOptions;
import org.hibernate.cache.cfg.spi.DomainDataRegionBuildingContext;
import org.hibernate.cache.cfg.spi.DomainDataRegionConfig;
import org.hibernate.cache.spi.DomainDataRegion;
import org.hibernate.cache.spi.support.DomainDataRegionImpl;
import org.hibernate.cache.spi.support.DomainDataStorageAccess;
import org.hibernate.cache.spi.support.RegionFactoryTemplate;
import org.hibernate.cache.spi.support.StorageAccess;
import org.hibernate.engine.spi.SessionFactoryImplementor;
import org.hibernate.engine.spi.SharedSessionContractImplementor;
import org.hibernate.query.NativeQuery;
import org.hibernate.resource.jdbc.spi.StatementInspector;
import org.junit.jupiter.api.Test;
import run.ratchet.api.RatchetOptions;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.store.entity.BatchEntity;
import run.ratchet.store.internal.NativeQueries;

class PostgresqlReturningCacheTest {
  @Test
  void returningBatchWritesRefreshOnlyTheirQualifiedCache() {
    var fixture = new PostgresqlTestFixture();
    var statements = new ArrayList<String>();
    try (EntityManagerFactory emf = cachedFactory(fixture, statements);
        EntityManager em = emf.createEntityManager()) {
      var store =
          PostgresqlJobStoreFactory.create(
              em, RatchetOptions.defaults(), mock(MetricsCollector.class));
      try {
        em.getTransaction().begin();
        UUID id = store.create(fixture.newPendingJob()).getId();
        assertTrue(store.tryPickUpJob(id, "returning-cache-test"));
        BatchEntity batch = new BatchEntity();
        batch.setId(id);
        batch.setTotalItems(4);
        store.saveBatch(batch);
        em.getTransaction().commit();

        assertBatch(emf, statements, id, 0, true);
        assertQueue(emf, statements, id, true);
        em.getTransaction().begin();
        statements.clear();
        assertEquals(1, store.incrementCompletedAtomic(id).completedItems());
        assertOneReturning(statements);
        assertBatch(emf, statements, id, 0, false);
        em.getTransaction().commit();
        assertBatch(emf, statements, id, 1, true);
        assertBatch(emf, statements, id, 1, false);
        assertQueue(emf, statements, id, false);

        em.getTransaction().begin();
        statements.clear();
        assertEquals(2, store.incrementCompletedAtomic(id).completedItems());
        assertOneReturning(statements);
        em.getTransaction().rollback();
        assertBatch(emf, statements, id, 1, true);
        assertQueue(emf, statements, id, false);
      } finally {
        if (em.getTransaction().isActive()) em.getTransaction().rollback();
        fixture.cleanupStore();
      }
    }
  }

  @Test
  void returningPreflushConvertsOptimisticLockFailureBeforeMutation() {
    var fixture = new PostgresqlTestFixture();
    var statements = new ArrayList<String>();
    try (EntityManagerFactory emf = cachedFactory(fixture, statements);
        EntityManager em = emf.createEntityManager();
        EntityManager concurrent = emf.createEntityManager()) {
      var store =
          PostgresqlJobStoreFactory.create(
              em, RatchetOptions.defaults(), mock(MetricsCollector.class));
      try {
        em.getTransaction().begin();
        UUID id = store.create(fixture.newPendingJob()).getId();
        BatchEntity batch = new BatchEntity();
        batch.setId(id);
        batch.setTotalItems(4);
        store.saveBatch(batch);
        em.getTransaction().commit();

        em.getTransaction().begin();
        em.find(BatchRow.class, id).completed = 3;
        concurrent.getTransaction().begin();
        assertEquals(
            1,
            concurrent
                .createNativeQuery(
                    "UPDATE scheduler_batch SET completed_items = 2, version = version + 1"
                        + " WHERE batch_id = ?")
                .setParameter(1, id)
                .executeUpdate());
        concurrent.getTransaction().commit();

        statements.clear();
        assertThrows(OptimisticLockException.class, () -> store.incrementCompletedAtomic(id));
        assertTrue(em.getTransaction().isActive());
        assertTrue(em.getTransaction().getRollbackOnly());
        assertTrue(statements.stream().anyMatch(sql -> sql.startsWith("update ")));
        assertTrue(
            statements.stream()
                .noneMatch(sql -> sql.toUpperCase(Locale.ROOT).contains("RETURNING")));
        em.getTransaction().rollback();
        assertBatch(emf, statements, id, 2, true);
      } finally {
        if (concurrent.getTransaction().isActive()) concurrent.getTransaction().rollback();
        if (em.getTransaction().isActive()) em.getTransaction().rollback();
        fixture.cleanupStore();
      }
    }
  }

  @Test
  void unavailableCacheEligibilityDoesNotRemoveOrdinaryQualifiedSpaces() {
    var fixture = new PostgresqlTestFixture();
    var statements = new ArrayList<String>();
    try (EntityManagerFactory emf = cachedFactory(fixture, statements);
        EntityManager em = emf.createEntityManager()) {
      var hibernate = emf.unwrap(SessionFactoryImplementor.class);
      var restricted = mock(SessionFactoryImplementor.class, delegatesTo(hibernate));
      doThrow(new UnsupportedOperationException("test cache option lookup failure"))
          .when(restricted)
          .getSessionFactoryOptions();
      var factoryFacade = mock(EntityManagerFactory.class);
      doReturn(restricted).when(factoryFacade).unwrap(SessionFactoryImplementor.class);
      var managerFacade = mock(EntityManager.class, delegatesTo(em));
      doReturn(factoryFacade).when(managerFacade).getEntityManagerFactory();

      var select = NativeQueries.create(managerFacade, "SELECT batch_id FROM scheduler_batch");
      assertTrue(
          select
              .unwrap(NativeQuery.class)
              .getSynchronizedQuerySpaces()
              .contains("public.scheduler_batch"));
      verify(restricted, never()).getSessionFactoryOptions();
      var returning =
          NativeQueries.create(
              managerFacade, "UPDATE scheduler_batch SET completed_items = 0 RETURNING batch_id");
      assertThrows(
          IllegalStateException.class,
          () -> NativeQueries.prepareReturning(managerFacade, returning, "scheduler_batch"));
      verify(restricted).getSessionFactoryOptions();
      assertTrue(statements.isEmpty());
    }
  }

  @Test
  void returningBatchWritesRefreshCollectionOnlyMapping() {
    var fixture = new PostgresqlTestFixture();
    var statements = new ArrayList<String>();
    try (EntityManagerFactory emf =
            cachedFactory(fixture, statements, "ratchet-postgresql-returning-collection-cache");
        EntityManager em = emf.createEntityManager()) {
      var store =
          PostgresqlJobStoreFactory.create(
              em, RatchetOptions.defaults(), mock(MetricsCollector.class));
      try {
        em.getTransaction().begin();
        UUID id = store.create(fixture.newPendingJob()).getId();
        assertTrue(store.tryPickUpJob(id, "returning-collection-test"));
        BatchEntity batch = new BatchEntity();
        batch.setId(id);
        batch.setTotalItems(4);
        store.saveBatch(batch);
        em.getTransaction().commit();

        assertCollection(emf, statements, id, 0, true);
        assertCollection(emf, statements, id, 0, false);
        assertQueue(emf, statements, id, true);
        em.getTransaction().begin();
        statements.clear();
        assertEquals(1, store.incrementCompletedAtomic(id).completedItems());
        assertOneReturning(statements);
        assertCollection(emf, statements, id, 0, false);
        em.getTransaction().commit();
        assertCollection(emf, statements, id, 1, true);
        assertCollection(emf, statements, id, 1, false);
        assertQueue(emf, statements, id, false);

        em.getTransaction().begin();
        statements.clear();
        assertEquals(2, store.incrementCompletedAtomic(id).completedItems());
        assertOneReturning(statements);
        assertCollection(emf, statements, id, 1, false);
        em.getTransaction().rollback();
        assertCollection(emf, statements, id, 1, true);
        assertCollection(emf, statements, id, 1, false);
        assertQueue(emf, statements, id, false);
      } finally {
        if (em.getTransaction().isActive()) em.getTransaction().rollback();
        fixture.cleanupStore();
      }
    }
  }

  private static void assertCollection(
      EntityManagerFactory emf, List<String> statements, UUID id, int completed, boolean dbRead) {
    try (EntityManager reader = emf.createEntityManager()) {
      var owner = reader.find(CollectionOwner.class, id);
      statements.clear();
      assertEquals(List.of(completed), List.copyOf(owner.completed));
      assertEquals(dbRead ? 1 : 0, statements.size());
    }
  }

  private static EntityManagerFactory cachedFactory(
      PostgresqlTestFixture fixture, List<String> statements) {
    return cachedFactory(fixture, statements, "ratchet-postgresql-returning-cache");
  }

  private static EntityManagerFactory cachedFactory(
      PostgresqlTestFixture fixture, List<String> statements, String unit) {
    var container = fixture.container();
    StatementInspector inspector =
        sql -> {
          statements.add(sql);
          return sql;
        };
    Map<String, Object> properties =
        Map.of(
            "jakarta.persistence.jdbc.url", container.getJdbcUrl(),
            "jakarta.persistence.jdbc.user", container.getUsername(),
            "jakarta.persistence.jdbc.password", container.getPassword(),
            "hibernate.cache.region.factory_class", TestCache.class.getName(),
            "hibernate.session_factory.statement_inspector", inspector);
    return Persistence.createEntityManagerFactory(unit, properties);
  }

  private static void assertBatch(
      EntityManagerFactory emf, List<String> statements, UUID id, int completed, boolean dbRead) {
    try (EntityManager reader = emf.createEntityManager()) {
      statements.clear();
      assertEquals(completed, reader.find(BatchRow.class, id).completed);
      assertEquals(dbRead ? 1 : 0, statements.size());
    }
  }

  private static void assertQueue(
      EntityManagerFactory emf, List<String> statements, UUID id, boolean dbRead) {
    try (EntityManager reader = emf.createEntityManager()) {
      statements.clear();
      assertNotNull(reader.find(QueueRow.class, id).pickedAt);
      assertEquals(dbRead ? 1 : 0, statements.size());
    }
  }

  private static void assertOneReturning(List<String> statements) {
    assertEquals(1, statements.size());
    assertTrue(statements.get(0).toUpperCase(Locale.ROOT).contains("RETURNING"));
  }

  @Entity
  @Cacheable
  @Table(name = "scheduler_batch", schema = "public")
  public static class BatchRow {
    @Id
    @Column(name = "batch_id")
    UUID id;

    @Column(name = "completed_items")
    int completed;

    @Version int version;
  }

  @Entity
  @Cacheable
  @Table(name = "scheduler_job_queue", schema = "public")
  public static class QueueRow {
    @Id
    @Column(name = "job_id")
    UUID id;

    @Column(name = "picked_at")
    Instant pickedAt;
  }

  @Entity
  @Cacheable
  @Table(name = "scheduler_job", schema = "public")
  public static class CollectionOwner {
    @Id
    @Column(name = "job_id")
    UUID id;

    @ElementCollection
    @CollectionTable(
        name = "scheduler_batch",
        schema = "public",
        joinColumns = @JoinColumn(name = "batch_id"))
    @Column(name = "completed_items")
    @Cache(usage = CacheConcurrencyStrategy.READ_WRITE)
    List<Integer> completed = new ArrayList<>();
  }

  public static class TestCache extends RegionFactoryTemplate {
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
