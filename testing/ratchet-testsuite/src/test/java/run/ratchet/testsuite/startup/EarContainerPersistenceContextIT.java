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

import org.jboss.arquillian.container.test.api.Deployer;
import org.jboss.arquillian.container.test.api.Deployment;
import org.jboss.arquillian.container.test.api.OperateOnDeployment;
import org.jboss.arquillian.container.test.api.RunAsClient;
import org.jboss.arquillian.junit5.ArquillianExtension;
import org.jboss.arquillian.test.api.ArquillianResource;
import org.jboss.shrinkwrap.api.spec.EnterpriseArchive;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(ArquillianExtension.class)
@DisabledIfSystemProperty(named = "ratchet.test.db.type", matches = "mongodb")
@RunAsClient
class EarContainerPersistenceContextIT {
  private static final StartupDeployment ONE = new StartupDeployment("startup-one-web");
  private static final StartupDeployment TWO = new StartupDeployment("startup-two-web");
  private static final StartupDeployment EJB = new StartupDeployment("startup-ejb-only");

  @ArquillianResource private Deployer deployer;

  @Deployment(name = "startup-one-web", managed = false, testable = false)
  public static EnterpriseArchive oneWebModule() {
    return ONE.ear(1, StartupJobs.class);
  }

  @Deployment(name = "startup-two-web", managed = false, testable = false)
  public static EnterpriseArchive twoWebModules() {
    return TWO.ear(2, StartupJobs.class);
  }

  @Deployment(name = "startup-ejb-only", managed = false, testable = false)
  public static EnterpriseArchive ejbOnly() {
    return EJB.ear(0, StartupJobs.class);
  }

  @Test
  @OperateOnDeployment("startup-one-web")
  void webModuleRunsJobs() throws Exception {
    StartupChecks.assertJobs(deployer, ONE, 1, StartupChecks.DEFAULT_PROVIDER);
  }

  @Test
  @OperateOnDeployment("startup-two-web")
  void bothWebModulesDeployAndStartOnce() throws Exception {
    StartupChecks.assertJobs(deployer, TWO, 2, StartupChecks.DEFAULT_PROVIDER);
  }

  @Test
  @OperateOnDeployment("startup-ejb-only")
  @DisabledIfSystemProperty(
      named = "testsuite.profile",
      matches = "glassfish-managed",
      disabledReason =
          "GlassFish 8 injects a null @PersistenceContext into an EAR/lib bean created inside an EJB invocation")
  void startupSingletonCommitsHeartbeatAndRegistersSchedule() throws Exception {
    StartupChecks.assertJobs(deployer, EJB, 0, StartupChecks.DEFAULT_PROVIDER);
  }
}
