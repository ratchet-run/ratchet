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
import org.jboss.shrinkwrap.api.spec.WebArchive;
import run.ratchet.testsuite.infra.JdbcDatabaseConfig;

/**
 * WildFly-specific datasource configuration strategy.
 *
 * <p>The datasource and JDBC driver are configured in standalone.xml via system property
 * expressions. The JDBC driver is installed as a WildFly module by the Maven build. Ordinary test
 * deployments share the server-level datasource.
 */
public class WildflyDataSourceStrategy implements DataSourceStrategy {

  @Override
  public void configureArchive(WebArchive archive, JdbcDatabaseConfig config) {
    // No-op: datasource is configured in standalone.xml with system property expressions.
    // The JDBC driver module and datasource are installed by the Maven build
    // (see wildfly-managed profile in pom.xml).
  }

  /** Give the checkpoint pressure deployment a pool independent of earlier test deployments. */
  public void configurePressurePool(RatchetArchiveBuilder deployment, String dbType) {
    String jndiName = "java:jboss/datasources/RatchetPressureDS";
    // WildFly resolves the connection properties from the same server configuration as RatchetDS.
    // language=XML
    String descriptor =
        """
        <datasources>
          <datasource jndi-name="%s" pool-name="RatchetPressureDS">
            <connection-url>${ratchet.test.db.url}</connection-url>
            <driver>${ratchet.test.db.driver.name}</driver>
            <transaction-isolation>TRANSACTION_READ_COMMITTED</transaction-isolation>
            <pool>
              <max-pool-size>%d</max-pool-size>
            </pool>
            <security>
              <user-name>${ratchet.test.db.username}</user-name>
              <password>${ratchet.test.db.password}</password>
            </security>
          </datasource>
        </datasources>
        """
            .formatted(jndiName, maximumPoolSize());
    deployment
        .addPersistenceXml(dbType, jndiName)
        .build()
        .addAsWebInfResource(new StringAsset(descriptor), "wildfly-pressure-ds.xml");
  }

  @Override
  public int maximumPoolSize() {
    return 20;
  }

  @Override
  public String jtaDataSourceName() {
    return "java:jboss/datasources/RatchetDS";
  }
}
