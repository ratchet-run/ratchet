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

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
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

@ExtendWith(ArquillianExtension.class)
@DisabledIfSystemProperty(named = "ratchet.test.db.type", matches = "mongodb")
@RunAsClient
class StartupFailureFailsDeploymentIT {
  private static final String NAME = "startup-failure";
  private static final StartupDeployment APP = new StartupDeployment(NAME);

  @ArquillianResource private Deployer deployer;

  @Deployment(name = NAME, managed = false, testable = false)
  public static WebArchive war() {
    return APP.war(TestRatchetOptionsProducer.class, FailingStartHook.class);
  }

  @Test
  void beforeStartFailureAbortsDeployment() throws Exception {
    String trace = StartupChecks.deploymentFailure(deployer, APP);
    String marker = FailingStartHook.marker(APP.nodeId());
    if (StartupDeployment.PROFILE.startsWith("openliberty")) {
      // The adapter only reports that the app did not start. Check the web container's exception
      // for this deployment, not the earlier error logged by Ratchet itself.
      Path log =
          Path.of(System.getProperty("openliberty.server.config.dir"), "logs", "messages.log");
      try (var lines = Files.lines(log)) {
        assertTrue(
            lines.anyMatch(line -> line.contains("SRVE0283E") && line.contains(marker)),
            () -> "Missing web startup failure " + marker + " in " + log);
      }
    } else {
      assertTrue(trace.contains(marker), trace);
    }
  }
}
