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
package run.ratchet.store.internal;

import jakarta.persistence.EntityManager;
import jakarta.persistence.PersistenceException;
import jakarta.persistence.Query;
import jakarta.persistence.metamodel.Metamodel;
import java.lang.reflect.Method;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.WeakHashMap;
import java.util.function.Consumer;
import run.ratchet.store.entity.ArchivedJobEntity;
import run.ratchet.store.entity.BatchEntity;
import run.ratchet.store.entity.BatchMetricsEntity;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionEntity;
import run.ratchet.store.entity.JobLogEntity;
import run.ratchet.store.entity.NodeEntity;
import run.ratchet.store.entity.ResourceLimitEntity;
import run.ratchet.store.entity.ResourcePermitEntity;
import run.ratchet.store.entity.WorkflowConditionEntity;

/** Creates SQL store queries with synchronized spaces for Ratchet's tables. */
public final class NativeQueries {
  private static final String NATIVE_SPACES = "org.hibernate.query.native.spaces";

  private static final Set<Class<?>> RATCHET_ENTITIES =
      Set.of(
          ArchivedJobEntity.class,
          BatchEntity.class,
          BatchMetricsEntity.class,
          JobEntity.class,
          JobExecutionEntity.class,
          JobLogEntity.class,
          NodeEntity.class,
          ResourceLimitEntity.class,
          ResourcePermitEntity.class,
          WorkflowConditionEntity.class);

  private static final Set<String> RATCHET_TABLES =
      Set.of(
          "ratchet_upgrade_check",
          "scheduler_batch",
          "scheduler_batch_metrics",
          "scheduler_business_key_reservation",
          "scheduler_event_outbox",
          "scheduler_idempotency_key",
          "scheduler_job",
          "scheduler_job_archive",
          "scheduler_job_execution",
          "scheduler_job_extension_state",
          "scheduler_job_log",
          "scheduler_job_properties",
          "scheduler_job_queue",
          "scheduler_job_tag",
          "scheduler_lock",
          "scheduler_node",
          "scheduler_partition",
          "scheduler_partition_set",
          "scheduler_recurring_job",
          "scheduler_recurring_job_archive",
          "scheduler_resource_limit",
          "scheduler_resource_permit",
          "scheduler_resource_waiter",
          "scheduler_workflow_condition");

  // Keep only strings in the values so a retired persistence unit can be collected.
  private static final Map<Metamodel, List<String>> SPACES =
      Collections.synchronizedMap(new WeakHashMap<>());

  // Cache eligibility is independent of the ordinary native-query flush metadata.
  private static final Map<Metamodel, ReturningCache> RETURNING_CACHE =
      Collections.synchronizedMap(new WeakHashMap<>());

  private NativeQueries() {}

  /**
   * Creates a native query with Ratchet's synchronized query spaces.
   *
   * @param em the store's entity manager
   * @param sql the SQL statement
   * @return the native query
   */
  public static Query create(EntityManager em, String sql) {
    return synchronize(em, em.createNativeQuery(sql));
  }

  /**
   * Creates a native query mapped to a result class with Ratchet's synchronized query spaces.
   *
   * @param em the store's entity manager
   * @param sql the SQL statement
   * @param resultClass the class to which rows are mapped
   * @return the native query
   */
  public static Query create(EntityManager em, String sql, Class<?> resultClass) {
    return synchronize(em, em.createNativeQuery(sql, resultClass));
  }

  private static Query synchronize(EntityManager em, Query query) {
    // Non-Hibernate providers ignore the vendor hint without loading the metadata adapter.
    Iterable<String> spaces = () -> spaces(em).iterator();
    query.setHint(NATIVE_SPACES, spaces);
    return query;
  }

  /**
   * Enlists Hibernate cache cleanup before executing a one-use native query that writes rows and
   * returns a result. Create the query with {@link #create(EntityManager, String)} and bind its
   * parameters before calling this method. Execute the returned query exactly once.
   *
   * @param em the entity manager that created the query
   * @param query the bound returning query
   * @param writtenTable the Ratchet table modified by the statement
   * @return the query to execute for its returned rows
   */
  public static Query prepareReturning(EntityManager em, Query query, String writtenTable) {
    if (!RATCHET_TABLES.contains(writtenTable)) {
      throw new IllegalArgumentException("Unknown returning mutation table " + writtenTable);
    }
    Metamodel metamodel = em.getMetamodel();
    if (metamodel == null) return query;
    ReturningCache cache =
        RETURNING_CACHE.computeIfAbsent(
            metamodel, ignored -> returningCache(em, metamodel.getClass()));
    if (!cache.resolved()) {
      throw new IllegalStateException(
          "Could not resolve Hibernate cache spaces for returning mutation on " + writtenTable);
    }
    Set<String> writes = cache.writeSpaces().get(writtenTable);
    if (writes != null) {
      HibernateReturningMutation.prepare(em, query, metamodel.getClass(), spaces(em), writes);
    }
    return query;
  }

  private static List<String> spaces(EntityManager em) {
    Metamodel metamodel = em.getMetamodel();
    if (metamodel == null) return List.of();
    List<String> cached = SPACES.get(metamodel);
    if (cached != null) return cached;
    List<String> resolved = hibernateSpaces(em, metamodel.getClass().getClassLoader());
    SPACES.put(metamodel, resolved);
    return resolved;
  }

  // Use Hibernate's public SPI on the provider's class loader, available in ORM 6 and 7.
  // Using it lazily avoids a Hibernate linkage requirement for JPA or the store module.
  private static List<String> hibernateSpaces(EntityManager em, ClassLoader loader) {
    try {
      var provider = HibernateFactory.unwrap(em, loader);
      if (provider == null) return List.of();
      var mapping = new HibernateMapping(provider);
      var identifiers = mapping.identifiers();
      Set<String> ratchetNames = new HashSet<>();
      for (String table : RATCHET_TABLES) {
        ratchetNames.add(identifiers.tableName(table));
      }
      // The bare identifiers also represent native-only tables with no mapped entities.
      Set<String> spaces = new LinkedHashSet<>(RATCHET_TABLES);
      Method entitySpaces = mapping.entityType().getMethod("getQuerySpaces");
      Method mappedClass = mapping.entityType().getMethod("getMappedClass");
      mapping.forEachEntity(
          entity ->
              addMappedSpaces(
                  spaces, ratchetNames, identifiers, entitySpaces, mappedClass, entity));

      Method collectionSpaces = mapping.collectionType().getMethod("getCollectionSpaces");
      mapping.forEachCollection(
          collection ->
              addMappedSpaces(
                  spaces, ratchetNames, identifiers, collectionSpaces, null, collection));
      return List.copyOf(spaces);
    } catch (ReflectiveOperationException
        | PersistenceException
        | LinkageError
        | SecurityException unavailable) {
      // An incomplete set can leave stale state. Empty retains the provider's existing behavior.
      return List.of();
    }
  }

  private static void addMappedSpaces(
      Set<String> spaces,
      Set<String> ratchetNames,
      HibernateIdentifiers identifiers,
      Method querySpaces,
      Method mappedClass,
      Object descriptor) {
    try {
      boolean ratchetEntity =
          mappedClass != null && RATCHET_ENTITIES.contains(mappedClass.invoke(descriptor));
      for (Object value : (Object[]) querySpaces.invoke(descriptor)) {
        if (value instanceof String space
            && (ratchetEntity || ratchetNames.contains(identifiers.tableName(space)))) {
          spaces.add(space);
        }
      }
    } catch (ReflectiveOperationException | RuntimeException failure) {
      // The visiting method wraps this failure in InvocationTargetException.
      throw new IllegalStateException("Could not resolve a Hibernate query space", failure);
    }
  }

  private static ReturningCache returningCache(EntityManager em, Class<?> jpaMetamodelType) {
    ClassLoader loader = jpaMetamodelType.getClassLoader();
    boolean hibernate = jpaMetamodelType.getName().startsWith("org.hibernate.");
    try {
      var provider = HibernateFactory.unwrap(em, loader);
      if (provider == null) return hibernate ? ReturningCache.UNAVAILABLE : ReturningCache.UNUSED;
      hibernate = true;
      Class<?> optionsType =
          Class.forName("org.hibernate.boot.spi.SessionFactoryOptions", false, loader);
      Object options =
          provider.type().getMethod("getSessionFactoryOptions").invoke(provider.factory());
      boolean l2 = (boolean) optionsType.getMethod("isSecondLevelCacheEnabled").invoke(options);
      boolean queryCache = (boolean) optionsType.getMethod("isQueryCacheEnabled").invoke(options);
      if (!l2 && !queryCache) return ReturningCache.UNUSED;

      List<String> flushSpaces = spaces(em);
      if (flushSpaces.isEmpty()) return ReturningCache.UNAVAILABLE;
      var mapping = new HibernateMapping(provider);
      var identifiers = mapping.identifiers();
      Map<String, String> tableNames = new HashMap<>();
      for (String table : RATCHET_TABLES) {
        tableNames.put(identifiers.tableName(table), table);
      }
      Map<String, String> tableBySpace = new HashMap<>();
      for (String space : flushSpaces) {
        String table = tableNames.get(identifiers.tableName(space));
        if (table != null) tableBySpace.put(space, table);
      }
      Set<String> cleanupTables = new HashSet<>();
      if (queryCache) cleanupTables.addAll(RATCHET_TABLES);
      if (l2 && !queryCache) {
        var caches = new HibernateCacheMappings(mapping);
        mapping.forEachEntity(
            entity -> caches.addCachedTables(entity, true, tableBySpace, cleanupTables));
        mapping.forEachCollection(
            collection -> caches.addCachedTables(collection, false, tableBySpace, cleanupTables));
      }
      Map<String, Set<String>> writes = new HashMap<>();
      tableBySpace.forEach(
          (space, table) -> {
            if (cleanupTables.contains(table)) {
              writes.computeIfAbsent(table, ignored -> new HashSet<>()).add(space);
            }
          });
      writes.replaceAll((table, matches) -> Set.copyOf(matches));
      return new ReturningCache(true, Map.copyOf(writes));
    } catch (ReflectiveOperationException
        | PersistenceException
        | LinkageError
        | SecurityException unavailable) {
      return hibernate ? ReturningCache.UNAVAILABLE : ReturningCache.UNUSED;
    }
  }

  private record ReturningCache(boolean resolved, Map<String, Set<String>> writeSpaces) {
    private static final ReturningCache UNAVAILABLE = new ReturningCache(false, Map.of());
    private static final ReturningCache UNUSED = new ReturningCache(true, Map.of());
  }

  private record HibernateFactory(Class<?> type, Object factory, ClassLoader loader) {
    static HibernateFactory unwrap(EntityManager em, ClassLoader loader)
        throws ReflectiveOperationException {
      Class<?> type =
          Class.forName("org.hibernate.engine.spi.SessionFactoryImplementor", false, loader);
      var emf = em.getEntityManagerFactory();
      if (emf == null) return null;
      Object factory = emf.unwrap(type);
      return factory == null ? null : new HibernateFactory(type, factory, loader);
    }
  }

  private record HibernateMapping(
      HibernateFactory provider,
      Object metamodel,
      Class<?> type,
      Class<?> entityType,
      Class<?> collectionType) {
    HibernateMapping(HibernateFactory provider) throws ReflectiveOperationException {
      this(
          provider,
          provider.type().getMethod("getMappingMetamodel").invoke(provider.factory()),
          Class.forName("org.hibernate.metamodel.MappingMetamodel", false, provider.loader()),
          Class.forName("org.hibernate.persister.entity.EntityPersister", false, provider.loader()),
          Class.forName(
              "org.hibernate.persister.collection.CollectionPersister", false, provider.loader()));
    }

    HibernateIdentifiers identifiers() throws ReflectiveOperationException {
      return new HibernateIdentifiers(provider.loader(), provider.type(), provider.factory());
    }

    void forEachEntity(Consumer<Object> visitor) throws ReflectiveOperationException {
      type.getMethod("forEachEntityDescriptor", Consumer.class).invoke(metamodel, visitor);
    }

    void forEachCollection(Consumer<Object> visitor) throws ReflectiveOperationException {
      type.getMethod("forEachCollectionDescriptor", Consumer.class).invoke(metamodel, visitor);
    }
  }

  private static final class HibernateCacheMappings {
    private final Object metamodel;
    private final Method entitySpaces;
    private final Method collectionSpaces;
    private final Method canWriteToCache;
    private final Method hasNaturalIdCache;
    private final Method entityName;
    private final Method participantCollections;
    private final Method collectionDescriptor;
    private final Method hasCollectionCache;

    HibernateCacheMappings(HibernateMapping mapping) throws ReflectiveOperationException {
      metamodel = mapping.metamodel();
      entitySpaces = mapping.entityType().getMethod("getQuerySpaces");
      collectionSpaces = mapping.collectionType().getMethod("getCollectionSpaces");
      canWriteToCache = mapping.entityType().getMethod("canWriteToCache");
      hasNaturalIdCache = mapping.entityType().getMethod("hasNaturalIdCache");
      entityName = mapping.entityType().getMethod("getEntityName");
      Class<?> spi =
          Class.forName(
              "org.hibernate.metamodel.spi.MappingMetamodelImplementor",
              false,
              mapping.provider().loader());
      participantCollections = spi.getMethod("getCollectionRolesByEntityParticipant", String.class);
      collectionDescriptor = mapping.type().getMethod("getCollectionDescriptor", String.class);
      hasCollectionCache = mapping.collectionType().getMethod("hasCache");
    }

    void addCachedTables(
        Object descriptor, boolean entity, Map<String, String> tableBySpace, Set<String> tables) {
      try {
        Method spaces = entity ? entitySpaces : collectionSpaces;
        for (Object space : (Object[]) spaces.invoke(descriptor)) {
          String table = tableBySpace.get(space);
          if (table != null && !tables.contains(table) && hasCache(descriptor, entity)) {
            tables.add(table);
          }
        }
      } catch (ReflectiveOperationException | RuntimeException failure) {
        throw new IllegalStateException("Could not resolve a Hibernate cache mapping", failure);
      }
    }

    private boolean hasCache(Object descriptor, boolean entity)
        throws ReflectiveOperationException {
      if (!entity) return (boolean) hasCollectionCache.invoke(descriptor);
      if ((boolean) canWriteToCache.invoke(descriptor)
          || (boolean) hasNaturalIdCache.invoke(descriptor)) return true;
      Object roles = participantCollections.invoke(metamodel, entityName.invoke(descriptor));
      if (roles instanceof Iterable<?> collections) {
        for (Object role : collections) {
          if ((boolean) hasCollectionCache.invoke(collectionDescriptor.invoke(metamodel, role))) {
            return true;
          }
        }
      }
      return false;
    }
  }

  private static final class HibernateIdentifiers {
    private final Object parser;
    private final Method parse;
    private final Method objectName;
    private final Object identifierHelper;
    private final Method canonicalName;

    HibernateIdentifiers(ClassLoader loader, Class<?> factoryType, Object factory)
        throws ReflectiveOperationException {
      Class<?> parserType =
          Class.forName("org.hibernate.boot.model.relational.QualifiedNameParser", false, loader);
      parser = parserType.getField("INSTANCE").get(null);
      parse = parserType.getMethod("parse", String.class);
      Class<?> nameType =
          Class.forName("org.hibernate.boot.model.relational.QualifiedName", false, loader);
      objectName = nameType.getMethod("getObjectName");

      Object services = factoryType.getMethod("getJdbcServices").invoke(factory);
      Class<?> servicesType =
          Class.forName("org.hibernate.engine.jdbc.spi.JdbcServices", false, loader);
      Object environment = servicesType.getMethod("getJdbcEnvironment").invoke(services);
      Class<?> environmentType =
          Class.forName("org.hibernate.engine.jdbc.env.spi.JdbcEnvironment", false, loader);
      identifierHelper = environmentType.getMethod("getIdentifierHelper").invoke(environment);
      Class<?> helperType =
          Class.forName("org.hibernate.engine.jdbc.env.spi.IdentifierHelper", false, loader);
      Class<?> identifierType =
          Class.forName("org.hibernate.boot.model.naming.Identifier", false, loader);
      canonicalName = helperType.getMethod("toMetaDataObjectName", identifierType);
    }

    String tableName(String space) throws ReflectiveOperationException {
      Object name = objectName.invoke(parse.invoke(parser, space));
      return (String) canonicalName.invoke(identifierHelper, name);
    }
  }
}
