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
package run.ratchet.testsuite.mariadb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import jakarta.inject.Inject;
import java.util.Arrays;
import java.util.Map;
import java.util.Properties;
import javax.naming.InitialContext;
import javax.sql.DataSource;
import org.jboss.arquillian.container.test.api.Deployment;
import org.jboss.shrinkwrap.api.spec.WebArchive;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import run.ratchet.store.spi.RatchetEntityManagerProvider;
import run.ratchet.testsuite.app.TestTransactionRunner;
import run.ratchet.testsuite.util.BaseRatchetIT;
import run.ratchet.testsuite.util.DataSourceStrategyFactory;
import run.ratchet.testsuite.util.RatchetArchiveBuilder;

/**
 * Checks the session that the server's pool gives the store on MariaDB: the driver, the isolation
 * level and snapshot isolation. MariaDB turns snapshot isolation on by default from 11.6.2, so the
 * test expects it on from that version and accepts any value before it.
 *
 * <p>The GlassFish and Payara pools read {@code ratchet.mysql.test.driver} and {@code
 * ratchet.mysql.test.isolation}. The WildFly datasource ignores them, but its settings equal the
 * defaults, so this test also fails when a server ignores a setting that the run asks for.
 */
@EnabledIfSystemProperty(named = "ratchet.test.db.type", matches = "mysql")
@EnabledIf("onMariaDb")
class MariadbPoolIT extends BaseRatchetIT {
  private static final String RESOURCE = "mariadb-pool.properties";

  @Inject private RatchetEntityManagerProvider entityManagers;
  @Inject private TestTransactionRunner transactions;

  // The server JVM does not get the image property, so it finds the deployment's resource instead.
  static boolean onMariaDb() {
    if (Thread.currentThread().getContextClassLoader().getResource(RESOURCE) != null) {
      return true;
    }
    String image = System.getProperty("ratchet.mysql.test.image", "");
    return image.startsWith("mariadb:") || image.contains("/mariadb:");
  }

  @Deployment
  public static WebArchive createDeployment() {
    String profile = System.getProperty("testsuite.profile", "wildfly-managed");
    String dbType = System.getProperty("ratchet.test.db.type", "mysql");
    String level = System.getProperty("ratchet.mysql.test.isolation", "2");
    String isolation = Map.of("2", "READ-COMMITTED", "4", "REPEATABLE-READ").get(level);
    if (isolation == null) {
      throw new IllegalArgumentException("ratchet.mysql.test.isolation must be 2 or 4: " + level);
    }
    boolean maria = "mariadb".equals(System.getProperty("ratchet.mysql.test.driver"));
    String driver = maria ? "MariaDB Connector/J" : "MySQL Connector/J";
    String datasource = DataSourceStrategyFactory.create().jtaDataSourceName();
    String properties =
        """
        isolation=%s
        driver=%s
        datasource=%s
        """;
    return RatchetArchiveBuilder.create()
        .addRatchetDependencies(profile, dbType)
        .addStoreInfrastructure()
        .addBeansXml()
        .addResource(properties.formatted(isolation, driver, datasource), RESOURCE)
        .build();
  }

  @Test
  void storeUsesConfiguredPoolWithSnapshotIsolation() throws Exception {
    var pool = new Properties();
    try (var in = Thread.currentThread().getContextClassLoader().getResourceAsStream(RESOURCE)) {
      pool.load(in);
    }
    // MariaDB before 11.1 names the isolation variable tx_isolation, and older servers have no
    // snapshot isolation variable. Read both by name so that every version answers.
    String sql =
        """
        SELECT VERSION(),
          (SELECT VARIABLE_VALUE FROM information_schema.SESSION_VARIABLES
           WHERE VARIABLE_NAME IN ('TRANSACTION_ISOLATION', 'TX_ISOLATION') LIMIT 1),
          (SELECT VARIABLE_VALUE FROM information_schema.SESSION_VARIABLES
           WHERE VARIABLE_NAME = 'INNODB_SNAPSHOT_ISOLATION')
        """;
    Object[] row =
        (Object[])
            transactions.call(
                () -> entityManagers.getEntityManager().createNativeQuery(sql).getSingleResult());
    String version = row[0].toString();
    int[] number =
        Arrays.stream(version.split("-", 2)[0].split("\\.")).mapToInt(Integer::parseInt).toArray();
    boolean snapshotByDefault = Arrays.compare(number, new int[] {11, 6, 2}) >= 0;
    DataSource datasource = InitialContext.doLookup(pool.getProperty("datasource"));
    try (var connection = datasource.getConnection()) {
      String driver = connection.getMetaData().getDriverName();
      assertAll(
          () -> assertTrue(version.contains("MariaDB"), "version " + version),
          () -> assertEquals(pool.getProperty("isolation"), row[1], "level " + row[1]),
          () -> {
            if (snapshotByDefault) assertEquals("ON", row[2], "snapshot on " + version);
          },
          () -> assertEquals(pool.getProperty("driver"), driver, "driver " + driver));
    }
  }
}
