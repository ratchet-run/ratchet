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
import org.jboss.arquillian.container.test.api.RunAsClient;
import org.jboss.arquillian.junit5.ArquillianExtension;
import org.jboss.arquillian.test.api.ArquillianResource;
import org.jboss.shrinkwrap.api.spec.EnterpriseArchive;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.extension.ExtendWith;

/**
 * An EJB module makes Payara build one CDI container for the whole EAR, so both web modules see the
 * same Ratchet beans and the same engine.
 */
@ExtendWith(ArquillianExtension.class)
@EnabledIfSystemProperty(named = "testsuite.profile", matches = "payara(-ee11)?-managed")
@DisabledIfSystemProperty(named = "ratchet.test.db.type", matches = "mongodb")
@RunAsClient
class PayaraCombinedCdiIT {
  private static final String NAME = "startup-combined-cdi";
  private static final StartupDeployment APP = new StartupDeployment(NAME);

  @ArquillianResource private Deployer deployer;

  @Deployment(name = NAME, managed = false, testable = false)
  public static EnterpriseArchive ear() {
    return APP.ear(2, true, StartupJobs.class);
  }

  @Test
  void bothWebModulesUseOneContainerAndOneEngine() throws Exception {
    StartupChecks.assertJobs(deployer, APP, 2, StartupChecks.DEFAULT_PROVIDER, 1);
  }
}
