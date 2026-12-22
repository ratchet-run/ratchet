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
import jakarta.persistence.FlushModeType;
import jakarta.persistence.PersistenceException;
import jakarta.persistence.Query;
import jakarta.persistence.metamodel.Metamodel;
import java.lang.ref.ReferenceQueue;
import java.lang.ref.WeakReference;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.WeakHashMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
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
          "scheduler_job_completion_receipt",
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

  // Keep mapping metadata independent of ordinary query spaces. Physical targets are resolved
  // in the calling transaction and are never stored here.
  private static final Map<Metamodel, ReturningCache> RETURNING_CACHE =
      Collections.synchronizedMap(new WeakHashMap<>());

  // Container proxies can forward equals and hashCode to a shared delegate.
  private static final ConcurrentHashMap<Object, String> PREFIXES = new ConcurrentHashMap<>();
  private static final ReferenceQueue<EntityManager> RELEASED = new ReferenceQueue<>();

  private static final class ManagerKey extends WeakReference<EntityManager> {
    private final int hash;

    ManagerKey(EntityManager em) {
      super(em, RELEASED);
      hash = System.identityHashCode(em);
    }

    @Override
    public int hashCode() {
      return hash;
    }

    @Override
    public boolean equals(Object other) {
      return this == other
          || (other instanceof Lookup lookup && lookup.em() != null && refersTo(lookup.em()));
    }
  }

  private record Lookup(EntityManager em) {
    @Override
    public int hashCode() {
      return System.identityHashCode(em);
    }

    @Override
    public boolean equals(Object other) {
      if (other instanceof ManagerKey key) return em != null && key.refersTo(em);
      return other instanceof Lookup lookup && em == lookup.em();
    }
  }

  private NativeQueries() {}

  /**
   * Dialect hook used by the MySQL store for MariaDB's snapshot isolation hint.
   *
   * @param em the exact entity manager to register
   * @param prefix the statement prefix, or an empty string to remove it
   */
  public static synchronized void prefixStatements(EntityManager em, String prefix) {
    // Drain released managers on binds to keep cleanup off the statement path.
    for (var key = RELEASED.poll(); key != null; key = RELEASED.poll()) {
      PREFIXES.remove(key);
    }
    PREFIXES.remove(new Lookup(em));
    if (!prefix.isEmpty()) PREFIXES.put(new ManagerKey(em), prefix);
  }

  private static String statement(EntityManager em, String sql) {
    if (PREFIXES.isEmpty()) return sql;
    String prefix = PREFIXES.get(new Lookup(em));
    return prefix == null ? sql : prefix + sql;
  }

  /**
   * Creates a native query with Ratchet's synchronized query spaces.
   *
   * @param em the store's entity manager
   * @param sql the SQL statement
   * @return the native query
   */
  public static Query create(EntityManager em, String sql) {
    return synchronize(em, JpaQueryFactories.createNative(em, statement(em, sql)));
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
    return synchronize(em, JpaQueryFactories.createNative(em, statement(em, sql), resultClass));
  }

  private static Query synchronize(EntityManager em, Query query) {
    // Non-Hibernate providers ignore the vendor hint without loading the metadata adapter.
    Iterable<String> spaces = () -> spaces(em).iterator();
    query.setHint(NATIVE_SPACES, spaces);
    return query;
  }

  /**
   * Enlists Hibernate cache cleanup before executing a one-use PostgreSQL query that writes rows
   * and returns a result. Create the query with {@link #create(EntityManager, String)} and bind its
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
    Set<String> candidates = cache.mappedSpaces().getOrDefault(writtenTable, Set.of());
    if (!cache.queryCache() && Collections.disjoint(candidates, cache.cacheSpaces())) return query;

    Set<String> physicalSpaces = resolvePostgresqlSpaces(em, writtenTable, candidates);
    Set<String> writes = new HashSet<>(physicalSpaces);
    if (cache.queryCache()) {
      writes.add(writtenTable);
    } else {
      writes.retainAll(cache.cacheSpaces());
    }
    if (writes.isEmpty() && physicalSpaces.isEmpty()) return query;

    Set<String> directRoles = new HashSet<>();
    Set<String> participantRoles = new HashSet<>();
    for (String space : writes) {
      directRoles.addAll(cache.collectionRoles().getOrDefault(space, Set.of()));
      participantRoles.addAll(cache.participantRoles().getOrDefault(space, Set.of()));
    }
    directRoles.removeAll(participantRoles);
    Set<String> flushSpaces = new LinkedHashSet<>(spaces(em));
    flushSpaces.addAll(physicalSpaces);
    HibernateReturningMutation.prepare(
        em, query, metamodel.getClass(), flushSpaces, writes, directRoles);
    return query;
  }

  private static Set<String> resolvePostgresqlSpaces(
      EntityManager em, String writtenTable, Set<String> candidates) {
    if (candidates.isEmpty() || candidates.equals(Set.of(writtenTable))) return candidates;
    if (!em.isJoinedToTransaction()) {
      throw new IllegalStateException("Returning mutations require a joined transaction");
    }
    // Resolve names against the transaction's search_path. OID comparison handles quoted names
    // and distinguishes a table from a same-named relation in another schema.
    String values = String.join(", ", Collections.nCopies(candidates.size(), "(CAST(? AS text))"));
    Query lookup =
        JpaQueryFactories.createNative(
                em,
                "SELECT space FROM (VALUES "
                    + values
                    + ") AS mapped(space) WHERE pg_catalog.to_regclass(space)"
                    + " = pg_catalog.to_regclass(?)")
            .setFlushMode(FlushModeType.COMMIT);
    int parameter = 1;
    for (String candidate : candidates) lookup.setParameter(parameter++, candidate);
    lookup.setParameter(parameter, writtenTable);
    Set<String> matched = new HashSet<>();
    for (Object row : lookup.getResultList()) matched.add((String) row);
    return matched;
  }

  private static List<String> spaces(EntityManager em) {
    Metamodel metamodel = em.getMetamodel();
    if (metamodel == null) return List.of();
    List<String> cached = SPACES.get(metamodel);
    if (cached != null) return cached;
    List<String> resolved = hibernateSpaces(em, metamodel.getClass().getClassLoader());
    // A successful lookup always includes the bare Ratchet table names.
    if (!resolved.isEmpty()) SPACES.put(metamodel, resolved);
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
            && (ratchetEntity || identifiers.matchesTable(space, ratchetNames))) {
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

      if (spaces(em).isEmpty()) return ReturningCache.UNAVAILABLE;
      var mapping = new HibernateMapping(provider);
      var identifiers = mapping.identifiers();
      Map<String, String> tableNames = new HashMap<>();
      for (String table : RATCHET_TABLES) {
        tableNames.put(identifiers.tableName(table), table);
      }
      Map<String, String> tableBySpace = new HashMap<>();
      Method entitySpaces = mapping.entityType().getMethod("getQuerySpaces");
      Method collectionSpaces = mapping.collectionType().getMethod("getCollectionSpaces");
      mapping.forEachEntity(
          entity ->
              collectReturningSpaces(tableBySpace, tableNames, identifiers, entitySpaces, entity));
      mapping.forEachCollection(
          collection ->
              collectReturningSpaces(
                  tableBySpace, tableNames, identifiers, collectionSpaces, collection));
      Set<String> cleanupSpaces = new HashSet<>();
      Map<String, Set<String>> participantRoles = new HashMap<>();
      Map<String, Set<String>> directCollections = new HashMap<>();
      if (l2) {
        var caches = new HibernateCacheMappings(mapping, tableBySpace.keySet());
        mapping.forEachEntity(entity -> caches.addEntity(entity, cleanupSpaces, participantRoles));
        mapping.forEachCollection(
            collection -> caches.addDirectCollection(collection, cleanupSpaces, directCollections));
      }
      Map<String, Set<String>> mappedSpaces = new HashMap<>();
      tableBySpace.forEach(
          (space, table) ->
              mappedSpaces.computeIfAbsent(table, ignored -> new HashSet<>()).add(space));
      return new ReturningCache(
          true,
          queryCache,
          immutableSets(mappedSpaces),
          Set.copyOf(cleanupSpaces),
          immutableSets(participantRoles),
          immutableSets(directCollections));
    } catch (ReflectiveOperationException
        | PersistenceException
        | LinkageError
        | SecurityException unavailable) {
      return hibernate ? ReturningCache.UNAVAILABLE : ReturningCache.UNUSED;
    }
  }

  private static void collectReturningSpaces(
      Map<String, String> tableBySpace,
      Map<String, String> tableNames,
      HibernateIdentifiers identifiers,
      Method querySpaces,
      Object descriptor) {
    try {
      for (Object value : (Object[]) querySpaces.invoke(descriptor)) {
        if (value instanceof String space) {
          String table = tableNames.get(identifiers.tableName(space));
          if (table != null) tableBySpace.put(space, table);
        }
      }
    } catch (ReflectiveOperationException | RuntimeException failure) {
      throw new IllegalStateException(
          "Could not resolve a Hibernate returning query space", failure);
    }
  }

  private static Map<String, Set<String>> immutableSets(Map<String, Set<String>> map) {
    map.replaceAll((key, values) -> Set.copyOf(values));
    return Map.copyOf(map);
  }

  private record ReturningCache(
      boolean resolved,
      boolean queryCache,
      Map<String, Set<String>> mappedSpaces,
      Set<String> cacheSpaces,
      Map<String, Set<String>> participantRoles,
      Map<String, Set<String>> collectionRoles) {
    private static final ReturningCache UNAVAILABLE =
        new ReturningCache(false, false, Map.of(), Set.of(), Map.of(), Map.of());
    private static final ReturningCache UNUSED =
        new ReturningCache(true, false, Map.of(), Set.of(), Map.of(), Map.of());
  }

  static List<Object> collectionCacheAccess(EntityManager em, ClassLoader loader, Set<String> roles)
      throws ReflectiveOperationException {
    var provider = HibernateFactory.unwrap(em, loader);
    if (provider == null) {
      throw new IllegalStateException("Hibernate collection cache metadata is unavailable");
    }
    var mapping = new HibernateMapping(provider);
    Method descriptor = mapping.type().getMethod("getCollectionDescriptor", String.class);
    Method cacheAccess = mapping.collectionType().getMethod("getCacheAccessStrategy");
    List<Object> regions = new ArrayList<>();
    for (String role : roles) {
      Object access = cacheAccess.invoke(descriptor.invoke(mapping.metamodel(), role));
      if (access == null) {
        throw new IllegalStateException(
            "Hibernate collection cache access is unavailable for " + role);
      }
      regions.add(access);
    }
    return regions;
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
    private final Set<String> mappedSpaces;
    private final Object metamodel;
    private final Method entitySpaces;
    private final Method collectionSpaces;
    private final Method canWriteToCache;
    private final Method hasNaturalIdCache;
    private final Method entityName;
    private final Method participantCollections;
    private final Method collectionDescriptor;
    private final Method collectionRole;
    private final Method hasCollectionCache;

    HibernateCacheMappings(HibernateMapping mapping, Set<String> mappedSpaces)
        throws ReflectiveOperationException {
      this.mappedSpaces = mappedSpaces;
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
      collectionRole = mapping.collectionType().getMethod("getRole");
      hasCollectionCache = mapping.collectionType().getMethod("hasCache");
    }

    void addEntity(
        Object descriptor, Set<String> cleanupSpaces, Map<String, Set<String>> participantRoles) {
      try {
        Set<String> spaces = spaces(descriptor, entitySpaces);
        if (spaces.isEmpty()) return;
        if ((boolean) canWriteToCache.invoke(descriptor)
            || (boolean) hasNaturalIdCache.invoke(descriptor)) {
          cleanupSpaces.addAll(spaces);
        }
        Object roles = participantCollections.invoke(metamodel, entityName.invoke(descriptor));
        if (roles instanceof Iterable<?> collectionRoles) {
          for (Object role : collectionRoles) {
            if ((boolean) hasCollectionCache.invoke(collectionDescriptor.invoke(metamodel, role))) {
              for (String space : spaces) {
                participantRoles
                    .computeIfAbsent(space, ignored -> new HashSet<>())
                    .add((String) role);
              }
              cleanupSpaces.addAll(spaces);
            }
          }
        }
      } catch (ReflectiveOperationException | RuntimeException failure) {
        throw new IllegalStateException(
            "Could not resolve a Hibernate entity cache mapping", failure);
      }
    }

    void addDirectCollection(
        Object descriptor, Set<String> cleanupSpaces, Map<String, Set<String>> directCollections) {
      try {
        if (!(boolean) hasCollectionCache.invoke(descriptor)) return;
        String role = (String) collectionRole.invoke(descriptor);
        for (String space : spaces(descriptor, collectionSpaces)) {
          cleanupSpaces.add(space);
          directCollections.computeIfAbsent(space, ignored -> new HashSet<>()).add(role);
        }
      } catch (ReflectiveOperationException | RuntimeException failure) {
        throw new IllegalStateException(
            "Could not resolve a Hibernate collection cache mapping", failure);
      }
    }

    private Set<String> spaces(Object descriptor, Method querySpaces)
        throws ReflectiveOperationException {
      Set<String> spaces = new HashSet<>();
      for (Object value : (Object[]) querySpaces.invoke(descriptor)) {
        if (value instanceof String space && mappedSpaces.contains(space)) spaces.add(space);
      }
      return spaces;
    }
  }

  private static final class HibernateIdentifiers {
    private static final String IDENTIFIER =
        "[\\p{L}\\p{N}_$#]+|\"(?:[^\"]|\"\")+\"|`(?:[^`]|``)+`|\\[(?:[^\\]]|\\]\\])+\\]";
    private static final Pattern TABLE_SPACE =
        Pattern.compile(
            "(?:(?:(?<catalog>%1$s)\\.(?<schema>%1$s)?|(?<qualifier>%1$s))\\.)?(?<table>%1$s)"
                .formatted(IDENTIFIER));

    private final Object identifierHelper;
    private final Method toIdentifier;
    private final Method objectName;
    private final Method catalogName;
    private final Method schemaName;
    private final String currentCatalog;
    private final String currentSchema;
    private final boolean catalogOnly;

    HibernateIdentifiers(ClassLoader loader, Class<?> factoryType, Object factory)
        throws ReflectiveOperationException {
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
      toIdentifier = identifierType.getMethod("toIdentifier", String.class);
      objectName = helperType.getMethod("toMetaDataObjectName", identifierType);
      catalogName = helperType.getMethod("toMetaDataCatalogName", identifierType);
      schemaName = helperType.getMethod("toMetaDataSchemaName", identifierType);

      Object qualifierSupport =
          environmentType.getMethod("getNameQualifierSupport").invoke(environment);
      catalogOnly = ((Enum<?>) qualifierSupport).name().equals("CATALOG");

      // Ratchet's SQL uses unqualified identifiers resolved by the connection. Prefer the JDBC
      // spelling verbatim because the current namespace may itself use quoted mixed-case names.
      Object metadata =
          environmentType.getMethod("getExtractedDatabaseMetaData").invoke(environment);
      Class<?> metadataType =
          Class.forName(
              "org.hibernate.engine.jdbc.env.spi.ExtractedDatabaseMetaData", false, loader);
      currentCatalog = namespace(metadataType, metadata, "getConnectionCatalogName", catalogName);
      currentSchema = namespace(metadataType, metadata, "getConnectionSchemaName", schemaName);
    }

    private String namespace(
        Class<?> metadataType, Object metadata, String accessor, Method normalize)
        throws ReflectiveOperationException {
      String value = (String) metadataType.getMethod(accessor).invoke(metadata);
      return value != null ? value : (String) normalize.invoke(identifierHelper, (Object) null);
    }

    String tableName(String space) throws ReflectiveOperationException {
      return tableName(TABLE_SPACE.matcher(space));
    }

    private String tableName(Matcher name) throws ReflectiveOperationException {
      return name.matches() ? normalize(name.group("table"), objectName) : null;
    }

    boolean matchesTable(String space, Set<String> tableNames) throws ReflectiveOperationException {
      // A query space can also be a SQL expression from @Subselect.
      var name = TABLE_SPACE.matcher(space);
      String table = tableName(name);
      if (table == null || !tableNames.contains(table)) return false;

      String catalog = name.group("catalog");
      String schema = name.group("schema");
      String qualifier = name.group("qualifier");
      // A two-part name uses the catalog on MySQL and the schema on schema-capable dialects.
      if (qualifier != null) {
        if (catalogOnly) catalog = qualifier;
        else schema = qualifier;
      }
      return (catalog == null || matchesNamespace(catalog, currentCatalog, catalogName))
          && (schema == null || matchesNamespace(schema, currentSchema, schemaName));
    }

    private boolean matchesNamespace(String name, String current, Method normalize)
        throws ReflectiveOperationException {
      return current != null && current.equals(normalize(name, normalize));
    }

    private String normalize(String name, Method normalize) throws ReflectiveOperationException {
      Object identifier;
      try {
        identifier = toIdentifier.invoke(null, name);
      } catch (InvocationTargetException rejected) {
        if (rejected.getCause() instanceof RuntimeException) return null;
        throw rejected;
      }
      return identifier == null ? null : (String) normalize.invoke(identifierHelper, identifier);
    }
  }
}
