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
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.WeakHashMap;
import java.util.function.Consumer;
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
      Class<?> factoryType =
          Class.forName("org.hibernate.engine.spi.SessionFactoryImplementor", false, loader);
      var emf = em.getEntityManagerFactory();
      if (emf == null) return List.of();
      Object factory = emf.unwrap(factoryType);
      if (factory == null) return List.of();
      Object metamodel = factoryType.getMethod("getMappingMetamodel").invoke(factory);
      Class<?> metamodelType =
          Class.forName("org.hibernate.metamodel.MappingMetamodel", false, loader);

      var identifiers = new HibernateIdentifiers(loader, factoryType, factory);
      Set<String> ratchetNames = new HashSet<>();
      for (String table : RATCHET_TABLES) {
        ratchetNames.add(identifiers.tableName(table));
      }
      // The bare identifiers also represent native-only tables with no mapped entities.
      Set<String> spaces = new LinkedHashSet<>(RATCHET_TABLES);
      Class<?> entityType =
          Class.forName("org.hibernate.persister.entity.EntityPersister", false, loader);
      Method entitySpaces = entityType.getMethod("getQuerySpaces");
      Method mappedClass = entityType.getMethod("getMappedClass");
      Consumer<Object> entities =
          entity ->
              addMappedSpaces(spaces, ratchetNames, identifiers, entitySpaces, mappedClass, entity);
      metamodelType
          .getMethod("forEachEntityDescriptor", Consumer.class)
          .invoke(metamodel, entities);

      Class<?> collectionType =
          Class.forName("org.hibernate.persister.collection.CollectionPersister", false, loader);
      Method collectionSpaces = collectionType.getMethod("getCollectionSpaces");
      Consumer<Object> collections =
          collection ->
              addMappedSpaces(
                  spaces, ratchetNames, identifiers, collectionSpaces, null, collection);
      metamodelType
          .getMethod("forEachCollectionDescriptor", Consumer.class)
          .invoke(metamodel, collections);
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

    String tableName(String name) throws ReflectiveOperationException {
      return normalize(name, objectName);
    }

    boolean matchesTable(String space, Set<String> tableNames) throws ReflectiveOperationException {
      // A query space can also be a SQL expression from @Subselect.
      var name = TABLE_SPACE.matcher(space);
      if (!name.matches()) return false;
      String table = tableName(name.group("table"));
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
