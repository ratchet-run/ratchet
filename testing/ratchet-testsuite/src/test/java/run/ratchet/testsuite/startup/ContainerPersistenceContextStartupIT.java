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
import org.jboss.shrinkwrap.api.spec.WebArchive;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;
import org.junit.jupiter.api.extension.ExtendWith;
import run.ratchet.testsuite.app.TestRatchetOptionsProducer;

@ExtendWith(ArquillianExtension.class)
@DisabledIfSystemProperty(named = "ratchet.test.db.type", matches = "mongodb")
@RunAsClient
class ContainerPersistenceContextStartupIT {
  private static final StartupDeployment DEFAULT = new StartupDeployment("startup-default");
  private static final StartupDeployment APPLICATION = new StartupDeployment("startup-application");
  private static final StartupDeployment DEPENDENT = new StartupDeployment("startup-dependent");

  @ArquillianResource private Deployer deployer;

  @Deployment(name = "startup-default", managed = false, testable = false)
  public static WebArchive defaultWar() {
    return DEFAULT.war(TestRatchetOptionsProducer.class, StartupServlet.class, StartupJobs.class);
  }

  @Deployment(name = "startup-application", managed = false, testable = false)
  public static WebArchive applicationWar() {
    return APPLICATION.war(
        TestRatchetOptionsProducer.class,
        StartupServlet.class,
        StartupJobs.class,
        ApplicationProvider.class);
  }

  @Deployment(name = "startup-dependent", managed = false, testable = false)
  public static WebArchive dependentWar() {
    return DEPENDENT.war(
        TestRatchetOptionsProducer.class,
        StartupServlet.class,
        StartupJobs.class,
        DependentProvider.class);
  }

  @Test
  @OperateOnDeployment("startup-default")
  void defaultProvider() throws Exception {
    StartupChecks.assertJobs(deployer, DEFAULT, 1, StartupChecks.DEFAULT_PROVIDER);
  }

  @Test
  @OperateOnDeployment("startup-application")
  void applicationScopedAlternative() throws Exception {
    StartupChecks.assertJobs(deployer, APPLICATION, 1, ApplicationProvider.class.getName());
  }

  @Test
  @OperateOnDeployment("startup-dependent")
  void dependentAlternative() throws Exception {
    StartupChecks.assertJobs(deployer, DEPENDENT, 1, DependentProvider.class.getName());
  }
}
