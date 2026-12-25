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
package run.ratchet.testsuite.startup;

import java.sql.DriverManager;
import java.util.Map;
import org.jboss.arquillian.container.test.api.Deployer;
import org.jboss.arquillian.container.test.api.Deployment;
import org.jboss.arquillian.container.test.api.RunAsClient;
import org.jboss.arquillian.junit5.ArquillianExtension;
import org.jboss.arquillian.test.api.ArquillianResource;
import org.jboss.shrinkwrap.api.spec.WebArchive;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;
import org.junit.jupiter.api.extension.ExtendWith;
import run.ratchet.testsuite.app.TestRatchetOptionsProducer;
import run.ratchet.testsuite.infra.JdbcContainerExtension;

/**
 * Checks that Ratchet releases a running job's claim before undeploy returns. On GlassFish and
 * Payara the WAR defines its own pool in WEB-INF/glassfish-resources.xml.
 */
@ExtendWith(ArquillianExtension.class)
@DisabledIfSystemProperty(named = "ratchet.test.db.type", matches = "mongodb")
@RunAsClient
class UndeployReleaseIT {
  private static final String NAME = "startup-undeploy-release";
  private static final StartupDeployment APP = new StartupDeployment(NAME);

  @ArquillianResource private Deployer deployer;

  @Deployment(name = NAME, managed = false, testable = false)
  public static WebArchive war() {
    return APP.war(
        TestRatchetOptionsProducer.class,
        Map.of("ratchet.lifecycle.shutdown-timeout", "PT2S"),
        UndeployReleaseJob.class,
        UndeployReleaseServlet.class);
  }

  @Test
  void undeployReleasesTheRunningClaimWithoutChargingAnAttempt() throws Exception {
    var config = JdbcContainerExtension.getConfig();
    try (var db = DriverManager.getConnection(config.url(), config.username(), config.password())) {
      UndeployRelease.check(deployer, APP, db, ignored -> {});
    }
  }
}
