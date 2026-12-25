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

import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import org.jboss.shrinkwrap.api.ShrinkWrap;
import org.jboss.shrinkwrap.api.asset.EmptyAsset;
import org.jboss.shrinkwrap.api.asset.StringAsset;
import org.jboss.shrinkwrap.api.spec.EnterpriseArchive;
import org.jboss.shrinkwrap.api.spec.JavaArchive;
import org.jboss.shrinkwrap.api.spec.WebArchive;
import run.ratchet.testsuite.app.TestRatchetOptionsProducer;
import run.ratchet.testsuite.app.TestRuntimeConfig;
import run.ratchet.testsuite.infra.JdbcContainerExtension;
import run.ratchet.testsuite.util.DataSourceStrategyFactory;
import run.ratchet.testsuite.util.RatchetArchiveBuilder;
import run.ratchet.testsuite.util.TestClassPolicy;

/** Client-side archive definitions. Each deployment must write its own first heartbeat. */
record StartupDeployment(String name, String nodeId) {
  private static final String DB = System.getProperty("ratchet.test.db.type", "mysql");
  static final String PROFILE = System.getProperty("testsuite.profile", "wildfly-managed");

  StartupDeployment(String name) {
    this(name, "startup-" + UUID.randomUUID());
  }

  WebArchive war(Class<?> optionsProducer, Class<?>... application) {
    return war(optionsProducer, Map.of(), application);
  }

  WebArchive war(
      Class<?> optionsProducer, Map<String, String> extraProperties, Class<?>... application) {
    var strategy = DataSourceStrategyFactory.create();
    return RatchetArchiveBuilder.forArchive(ShrinkWrap.create(WebArchive.class, name + ".war"))
        .addRatchetDependencies(PROFILE, DB)
        .addPersistenceXml(DB, strategy.jtaDataSourceName())
        .addDataSource(strategy)
        .addClasses(optionsProducer, TestRuntimeConfig.class, TestClassPolicy.class)
        .addClasses(application)
        .addResource(config(false, extraProperties), "ratchet-testsuite.properties")
        .addBeansXml()
        .build();
  }

  EnterpriseArchive ear(int webModules, Class<?>... application) {
    return ear(webModules, webModules == 0, application);
  }

  // On Payara, an EJB module gives the whole EAR one CDI container.
  EnterpriseArchive ear(int webModules, boolean ejbModule, Class<?>... application) {
    var strategy = DataSourceStrategyFactory.create();
    var ear = earLibraries(strategy.jtaDataSourceName(), Map.of(), application);
    strategy.configureEnterpriseArchive(ear, JdbcContainerExtension.getConfig());

    StringBuilder modules = new StringBuilder();
    if (ejbModule) {
      ear.addAsModule(
          ShrinkWrap.create(JavaArchive.class, "startup-ejb.jar")
              .addClass(EjbStart.class)
              .addAsManifestResource(EmptyAsset.INSTANCE, "beans.xml"));
      modules.append("<module><ejb>startup-ejb.jar</ejb></module>");
    }
    for (int i = 0; i < webModules; i++) {
      String context = context(i);
      WebArchive war =
          ShrinkWrap.create(WebArchive.class, context + ".war")
              // A combined CDI container requires distinct bean classes in the two archives.
              .addClass(i == 0 ? StartupServlet.class : SecondStartupServlet.class)
              .addAsWebInfResource(EmptyAsset.INSTANCE, "beans.xml");
      if (PROFILE.startsWith("openliberty")) {
        war.addClass(EarWebStart.class);
      }
      ear.addAsModule(war);
      modules.append(
          """
          <module><web><web-uri>%1$s.war</web-uri><context-root>/%1$s</context-root></web></module>
          """
              .formatted(context));
    }
    return describe(ear, modules.toString());
  }

  EnterpriseArchive earLibraries(
      String jndi, Map<String, String> properties, Class<?>... application) {
    JavaArchive support =
        ShrinkWrap.create(JavaArchive.class, "startup-app.jar")
            .addClasses(
                TestRatchetOptionsProducer.class, TestRuntimeConfig.class, TestClassPolicy.class)
            .addClasses(application)
            .addAsResource(
                new StringAsset(config(true, properties)), "ratchet-testsuite.properties")
            .addAsManifestResource(EmptyAsset.INSTANCE, "beans.xml");
    JavaArchive unit =
        ShrinkWrap.create(JavaArchive.class, "startup-pu.jar")
            .addAsManifestResource(
                new StringAsset(RatchetArchiveBuilder.persistenceXmlContent(DB, jndi)),
                "persistence.xml");
    return ShrinkWrap.create(EnterpriseArchive.class, name + ".ear")
        .addAsLibraries(RatchetArchiveBuilder.ratchetDependencyFiles(PROFILE, DB))
        .addAsLibraries(support, unit);
  }

  static EnterpriseArchive describe(EnterpriseArchive ear, String modules) {
    String descriptor =
        """
        <application xmlns="https://jakarta.ee/xml/ns/jakartaee" version="10">
          %s
        </application>
        """
            .formatted(modules);
    return ear.addAsManifestResource(new StringAsset(descriptor), "application.xml");
  }

  String context(int index) {
    return index == 0 ? name : name + "-" + index;
  }

  private String config(boolean ear, Map<String, String> extraProperties) {
    var properties = new HashMap<>(extraProperties);
    properties.put("ratchet.node.id", nodeId);
    if (ear && PROFILE.startsWith("wildfly")) {
      // WildFly can fire the library event outside a component naming context.
      properties.put(
          "ratchet.worker.job-executor-jndi", "java:jboss/ee/concurrency/executor/default");
      properties.put(
          "ratchet.worker.scheduled-executor-jndi", "java:jboss/ee/concurrency/scheduler/default");
      properties.put(
          "ratchet.worker.thread-factory-jndi", "java:jboss/ee/concurrency/factory/default");
    }
    return RatchetArchiveBuilder.testRuntimeConfigContent(DB, properties);
  }
}
