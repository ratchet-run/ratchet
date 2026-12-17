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
package run.ratchet.store.sql.api;

import java.util.Locale;

/**
 * SQL store identities available to framework adapters even when no dialect is installed. Names are
 * strings so inspecting the catalog never loads optional provider classes.
 */
public enum SqlDialectMetadata {
  POSTGRESQL("Postgresql", false, "postgres"),
  MYSQL("Mysql", true, "mysql", "mariadb"),
  ORACLE("Oracle", true, "oracle"),
  SQLSERVER("Sqlserver", true, "sql server", "microsoft");

  private final String title;
  private final boolean hasConverters;
  private final String[] aliases;

  SqlDialectMetadata(String title, boolean hasConverters, String... aliases) {
    this.title = title;
    this.hasConverters = hasConverters;
    this.aliases = aliases;
  }

  /** Match the JDBC database product name, preserving the order of the supported dialects. */
  public static SqlDialectMetadata forProduct(String productName) {
    String product = productName.toLowerCase(Locale.ROOT);
    for (var dialect : values()) {
      for (String alias : dialect.aliases) {
        if (product.contains(alias)) return dialect;
      }
    }
    throw new IllegalStateException("Ratchet does not support database product '" + product + "'");
  }

  public String id() {
    return name().toLowerCase(Locale.ROOT);
  }

  public String classPrefix() {
    return title;
  }

  public String artifactId() {
    return "ratchet-store-" + id();
  }

  public String jpaMappingFile() {
    return "META-INF/orm-" + id() + ".xml";
  }

  private String storePackage() {
    return "run.ratchet.store." + id();
  }

  public String providerClassName() {
    return storePackage() + "." + title + "SqlDialectProvider";
  }

  public String migrationDialectClassName() {
    return storePackage() + "." + title + "SchemaMigrationDialect";
  }

  public String converterPackage() {
    return hasConverters ? storePackage() + ".converter" : null;
  }
}
