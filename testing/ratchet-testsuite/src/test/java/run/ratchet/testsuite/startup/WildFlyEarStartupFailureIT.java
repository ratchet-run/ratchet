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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.regex.Pattern;
import org.jboss.arquillian.container.test.api.Deployer;
import org.jboss.arquillian.container.test.api.Deployment;
import org.jboss.arquillian.container.test.api.RunAsClient;
import org.jboss.arquillian.junit5.ArquillianExtension;
import org.jboss.arquillian.test.api.ArquillianResource;
import org.jboss.shrinkwrap.api.spec.EnterpriseArchive;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(ArquillianExtension.class)
@EnabledIfSystemProperty(named = "testsuite.profile", matches = "wildfly(-ee11)?-managed")
@DisabledIfSystemProperty(named = "ratchet.test.db.type", matches = "mongodb")
@RunAsClient
class WildFlyEarStartupFailureIT {
  private static final String NAME = "startup-ear-failure";
  private static final StartupDeployment APP = new StartupDeployment(NAME);
  private static final String EVENT = "WeldEndInitService";
  private static final String WEB = "org.wildfly.undertow.deployment.";

  @ArquillianResource private Deployer deployer;

  @Deployment(name = NAME, managed = false, testable = false)
  public static EnterpriseArchive ear() {
    return APP.ear(1, StartupJobs.class, FailingStartHook.class);
  }

  @Test
  void eventAndWebListenerPropagateTheSameFailure() {
    String trace = StartupChecks.deploymentFailure(deployer, APP);
    assertSharedFailure(trace, FailingStartHook.marker(APP.nodeId()));
  }

  static void assertSharedFailure(String trace, String marker) {
    Pattern cause = Pattern.compile(Pattern.quote(marker) + "[a-f0-9-]{36}");
    assertEquals(causeFor(EVENT, trace, cause), causeFor(WEB, trace, cause));
  }

  private static String causeFor(String service, String trace, Pattern pattern) {
    // The two services race. Bound each search by the other service so a single reported cause
    // cannot satisfy both assertions, even when the adapter repeats the management response.
    int start = trace.indexOf(service);
    assertTrue(start >= 0, () -> "Missing " + service + " in " + trace);
    int end = trace.indexOf(service.equals(EVENT) ? WEB : EVENT, start);
    var cause = pattern.matcher(trace).region(start, end < 0 ? trace.length() : end);
    assertTrue(cause.find(), () -> "No startup cause for " + service + " in " + trace);
    return cause.group();
  }
}
