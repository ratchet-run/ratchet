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
package run.ratchet.spring.boot.autoconfigure.jpa;

import jakarta.persistence.EntityManager;
import java.sql.SQLException;
import java.util.function.Supplier;
import javax.sql.DataSource;
import org.springframework.util.ClassUtils;
import run.ratchet.api.RatchetOptions;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.spring.boot.autoconfigure.internal.jpa.RatchetJpaAotSettings;
import run.ratchet.store.migration.SchemaMigrationDialect;
import run.ratchet.store.mysql.MysqlJobStoreFactory;
import run.ratchet.store.mysql.MysqlSchemaMigrationDialect;
import run.ratchet.store.oracle.OracleJobStoreFactory;
import run.ratchet.store.oracle.OracleSchemaMigrationDialect;
import run.ratchet.store.postgresql.PostgresqlJobStoreFactory;
import run.ratchet.store.postgresql.PostgresqlSchemaMigrationDialect;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.sql.api.SqlDialectMetadata;
import run.ratchet.store.sql.api.SqlJobStore;
import run.ratchet.store.sqlserver.SqlserverJobStoreFactory;
import run.ratchet.store.sqlserver.SqlserverSchemaMigrationDialect;

/** Supported SQL stores selected from the application's JDBC metadata. */
enum SqlStoreVendor {
  POSTGRESQL,
  MYSQL,
  ORACLE,
  SQLSERVER;

  private final SqlDialectMetadata dialect = SqlDialectMetadata.valueOf(name());

  static SqlStoreVendor detect(DataSource dataSource) {
    try (var connection = dataSource.getConnection()) {
      var dialect =
          SqlDialectMetadata.forProduct(connection.getMetaData().getDatabaseProductName());
      return validateAotVendor(valueOf(dialect.name()));
    } catch (SQLException e) {
      throw new IllegalStateException("Ratchet could not inspect the configured DataSource", e);
    }
  }

  private static SqlStoreVendor validateAotVendor(SqlStoreVendor detected) {
    String expected = RatchetJpaAotSettings.get("vendor");
    if (expected != null && !detected.name().equals(expected)) {
      throw new IllegalStateException(
          "Ratchet executable was built for "
              + expected
              + " but the configured database is "
              + detected);
    }
    return detected;
  }

  String providerClassName() {
    return dialect.providerClassName();
  }

  String adapterClassName() {
    return SqlStoreVendor.class.getName() + "$" + dialect.classPrefix() + "Vendor";
  }

  private Vendor adapter() {
    // Only the installed store's adapter is registered by AOT. There are no static call edges
    // from this dispatcher to absent, optional store implementations in native-image analysis.
    try {
      return (Vendor)
          ClassUtils.forName(adapterClassName(), getClass().getClassLoader())
              .getDeclaredConstructor()
              .newInstance();
    } catch (ReflectiveOperationException | LinkageError failure) {
      throw new IllegalStateException(
          "Ratchet requires run.ratchet:" + dialect.artifactId(), failure);
    }
  }

  Class<? extends JobStore> storeType() {
    // The proxy interface is shared, but the selected dialect still requires its store artifact.
    try {
      Class.forName(providerClassName(), false, getDeclaringClass().getClassLoader());
      return SqlJobStore.class;
    } catch (ClassNotFoundException | LinkageError e) {
      throw missingVendor("SQL dialect provider", e);
    }
  }

  SchemaMigrationDialect migrationDialect() {
    return requireVendor("schema migration dialect", () -> adapter().migrationDialect());
  }

  JobStore createStore(
      EntityManager entityManager, RatchetOptions options, MetricsCollector metrics) {
    return requireVendor("JobStore", () -> adapter().createStore(entityManager, options, metrics));
  }

  interface Vendor {

    SchemaMigrationDialect migrationDialect();

    JobStore createStore(
        EntityManager entityManager, RatchetOptions options, MetricsCollector metrics);
  }

  String jpaMappingFile() {
    return dialect.jpaMappingFile();
  }

  private <T> T requireVendor(String capability, Supplier<T> supplier) {
    try {
      return supplier.get();
    } catch (LinkageError e) {
      throw missingVendor(capability, e);
    }
  }

  private IllegalStateException missingVendor(String capability, Throwable cause) {
    return new IllegalStateException(
        "Ratchet detected "
            + name()
            + " but its "
            + capability
            + " is unavailable. Add run.ratchet:"
            + dialect.artifactId()
            + " to the application dependencies.",
        cause);
  }

  static final class PostgresqlVendor implements Vendor {
    public SchemaMigrationDialect migrationDialect() {
      return new PostgresqlSchemaMigrationDialect();
    }

    public JobStore createStore(
        EntityManager entityManager, RatchetOptions options, MetricsCollector metrics) {
      return PostgresqlJobStoreFactory.create(entityManager, options, metrics);
    }
  }

  static final class MysqlVendor implements Vendor {
    public SchemaMigrationDialect migrationDialect() {
      return new MysqlSchemaMigrationDialect();
    }

    public JobStore createStore(
        EntityManager entityManager, RatchetOptions options, MetricsCollector metrics) {
      return MysqlJobStoreFactory.create(entityManager, options, metrics);
    }
  }

  static final class OracleVendor implements Vendor {
    public SchemaMigrationDialect migrationDialect() {
      return new OracleSchemaMigrationDialect();
    }

    public JobStore createStore(
        EntityManager entityManager, RatchetOptions options, MetricsCollector metrics) {
      return OracleJobStoreFactory.create(entityManager, options, metrics);
    }
  }

  static final class SqlserverVendor implements Vendor {
    public SchemaMigrationDialect migrationDialect() {
      return new SqlserverSchemaMigrationDialect();
    }

    public JobStore createStore(
        EntityManager entityManager, RatchetOptions options, MetricsCollector metrics) {
      return SqlserverJobStoreFactory.create(entityManager, options, metrics);
    }
  }
}
