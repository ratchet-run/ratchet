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
package run.ratchet.testsuite.util;

import org.jboss.shrinkwrap.api.asset.StringAsset;
import org.jboss.shrinkwrap.api.spec.EnterpriseArchive;
import org.jboss.shrinkwrap.api.spec.WebArchive;
import org.jboss.shrinkwrap.resolver.api.maven.Maven;
import run.ratchet.testsuite.infra.JdbcDatabaseConfig;

final class GlassFishResources {

  static final int MAXIMUM_POOL_SIZE = 32;
  static final String JTA_DATASOURCE = "java:app/jdbc/RatchetDS";

  /**
   * The MySQL pool's driver: {@code mysql} (default) or {@code mariadb} for MariaDB Connector/J.
   */
  static final String MYSQL_DRIVER = "ratchet.mysql.test.driver";

  /** The MySQL pool's JDBC isolation level: 2 (READ COMMITTED, default) or 4 (REPEATABLE READ). */
  static final String MYSQL_ISOLATION = "ratchet.mysql.test.isolation";

  private GlassFishResources() {}

  static void addResources(WebArchive archive, JdbcDatabaseConfig config, String doctype) {
    archive.addAsWebInfResource(
        new StringAsset(resourcesXml(config, doctype)), "glassfish-resources.xml");
    archive.addAsLibraries(
        Maven.configureResolver()
            .loadPomFromFile("pom.xml", config.dbType())
            .resolve(driverCoordinates(config.dbType()))
            .withTransitivity()
            .asFile());
  }

  static void addEarResources(EnterpriseArchive ear, JdbcDatabaseConfig config, String doctype) {
    ear.addAsManifestResource(
        new StringAsset(resourcesXml(config, doctype)), "glassfish-resources.xml");
    ear.addAsLibraries(
        Maven.configureResolver()
            .loadPomFromFile("pom.xml", config.dbType())
            .resolve(driverCoordinates(config.dbType()))
            .withTransitivity()
            .asFile());
  }

  /**
   * The pool keeps no idle connections. A WAR's pool outlives Ratchet's shutdown, but GlassFish
   * removes an EAR's pool, defined in META-INF/glassfish-resources.xml, before any web module
   * stops. A poll in that gap makes GlassFish build the pool again, and nothing closes that pool.
   * With the default of 8 idle connections, about 13 such pools used up the process limit of the
   * Oracle test database, and every later deployment failed.
   */
  private static String resourcesXml(JdbcDatabaseConfig config, String doctype) {
    // language=XML
    String template =
        """
        <?xml version="1.0" encoding="UTF-8"?>
        %s
        <resources>
          <jdbc-connection-pool name="RatchetPool"
                                res-type="javax.sql.DataSource"
                                datasource-classname="%s"
                                steady-pool-size="0"
                                max-pool-size="%d"
                                transaction-isolation-level="%s"
                                is-isolation-level-guaranteed="true">
            <property name="URL" value="%s"/>
            <property name="User" value="%s"/>
            <property name="Password" value="%s"/>
        %s\
          </jdbc-connection-pool>
          <jdbc-resource enabled="true"
                         jndi-name="%s"
                         object-type="user"
                         pool-name="RatchetPool"/>
        </resources>
        """;
    // MariaDB Connector/J accepts only jdbc:mariadb: URLs and needs neither MySQL property.
    boolean mariadb = mariadbDriver(config.dbType());
    return template.formatted(
        doctype,
        mariadb
            ? "org.mariadb.jdbc.MariaDbDataSource"
            : DataSourceResources.dataSourceClassName(config.dbType()),
        MAXIMUM_POOL_SIZE,
        isolation(config.dbType()),
        DataSourceResources.xml(
            mariadb ? config.url().replaceFirst("^jdbc:mysql:", "jdbc:mariadb:") : config.url()),
        DataSourceResources.xml(config.username()),
        DataSourceResources.xml(config.password()),
        mariadb ? "" : mysqlProperties(config.dbType()),
        JTA_DATASOURCE);
  }

  private static boolean mariadbDriver(String dbType) {
    String driver = System.getProperty(MYSQL_DRIVER, "mysql");
    return switch (driver) {
      case "mysql" -> false;
      case "mariadb" -> "mysql".equals(dbType);
      default -> throw new IllegalArgumentException(MYSQL_DRIVER + " must be mysql or mariadb");
    };
  }

  private static String isolation(String dbType) {
    String level = "mysql".equals(dbType) ? System.getProperty(MYSQL_ISOLATION, "2") : "2";
    return switch (level) {
      case "2" -> "read-committed";
      case "4" -> "repeatable-read";
      default -> throw new IllegalArgumentException(MYSQL_ISOLATION + " must be 2 or 4");
    };
  }

  private static String mysqlProperties(String dbType) {
    if (!"mysql".equals(dbType)) {
      return "";
    }
    // language=XML
    return """
            <property name="sslMode" value="DISABLED"/>
            <property name="allowPublicKeyRetrieval" value="true"/>
        """;
  }

  private static String driverCoordinates(String dbType) {
    return mariadbDriver(dbType)
        ? "org.mariadb.jdbc:mariadb-java-client"
        : DataSourceResources.driverCoordinates(dbType);
  }
}
