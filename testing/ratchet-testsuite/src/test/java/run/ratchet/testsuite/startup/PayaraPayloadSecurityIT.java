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

import java.util.Map;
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
@EnabledIfSystemProperty(named = "testsuite.profile", matches = "payara(-ee11)?-managed")
@DisabledIfSystemProperty(named = "ratchet.test.db.type", matches = "mongodb")
@RunAsClient
class PayaraPayloadSecurityIT {
  private static final String NAME = "startup-payload-security";
  private static final StartupDeployment APP = new StartupDeployment(NAME);

  @ArquillianResource private Deployer deployer;

  @Deployment(name = NAME, managed = false, testable = false)
  public static EnterpriseArchive ear() {
    return APP.ear(2, false, Map.of(1, SecondModuleMaskingPolicy.class), StartupJobs.class);
  }

  @Test
  void moduleLocalMaskingPolicyAbortsDeploymentAndLeavesNoHeartbeat() throws Exception {
    String trace = StartupChecks.deploymentFailure(deployer, APP);
    deployer.undeploy(NAME);
    assertTrue(
        trace.contains("PayloadMaskingPolicy (owner: ")
            && trace.contains(SecondModuleMaskingPolicy.class.getName()),
        trace);
    StartupChecks.assertNoHeartbeat(APP);
  }
}
