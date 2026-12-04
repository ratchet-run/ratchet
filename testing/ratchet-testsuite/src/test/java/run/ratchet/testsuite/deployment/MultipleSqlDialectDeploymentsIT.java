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
package run.ratchet.testsuite.deployment;

import static org.junit.jupiter.api.Assertions.*;

import jakarta.enterprise.inject.spi.Extension;
import java.io.File;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.jboss.arquillian.container.test.api.Deployment;
import org.jboss.arquillian.container.test.api.OperateOnDeployment;
import org.jboss.arquillian.container.test.api.RunAsClient;
import org.jboss.arquillian.junit5.ArquillianExtension;
import org.jboss.arquillian.test.api.ArquillianResource;
import org.jboss.logging.Logger;
import org.jboss.shrinkwrap.api.ShrinkWrap;
import org.jboss.shrinkwrap.api.asset.StringAsset;
import org.jboss.shrinkwrap.api.spec.EnterpriseArchive;
import org.jboss.shrinkwrap.api.spec.JavaArchive;
import org.jboss.shrinkwrap.api.spec.WebArchive;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.extension.ExtendWith;
import run.ratchet.api.RatchetOptions;
import run.ratchet.store.spi.JobStore;

@ExtendWith(ArquillianExtension.class)
@EnabledIfSystemProperty(named = "testsuite.profile", matches = "wildfly-ee11-managed")
@EnabledIfSystemProperty(named = "ratchet.test.db.type", matches = "postgresql")
@RunAsClient
public class MultipleSqlDialectDeploymentsIT {
  @Deployment(name = "war", testable = false)
  public static WebArchive war() throws Exception {
    return web("mixed-dialects-web.war").addAsLibraries(libraries()).addAsLibrary(extension());
  }

  @Deployment(name = "ear", testable = false)
  public static EnterpriseArchive ear() throws Exception {
    return ShrinkWrap.create(EnterpriseArchive.class, "mixed-dialects.ear")
        .addAsLibraries(libraries())
        .addAsLibrary(extension())
        .addAsModule(web("mixed-dialects-ear.war"))
        .addAsManifestResource(
            new StringAsset(
                """
                <application xmlns="https://jakarta.ee/xml/ns/jakartaee" version="10">
                  <module><web><web-uri>mixed-dialects-ear.war</web-uri><context-root>/mixed-dialects-ear</context-root></web></module>
                </application>\
                """),
            "application.xml");
  }

  private static WebArchive web(String name) {
    return ShrinkWrap.create(WebArchive.class, name)
        .addClass(MultipleDialectServlet.class)
        .addAsWebInfResource(beans(), "beans.xml");
  }

  private static JavaArchive extension() {
    return ShrinkWrap.create(JavaArchive.class, "no-database-fixture.jar")
        .addClasses(NoDatabaseExtension.class, NoDatabaseExtension.Inputs.class)
        .addAsServiceProvider(Extension.class, NoDatabaseExtension.class)
        .addAsManifestResource(beans(), "beans.xml");
  }

  private static StringAsset beans() {
    return new StringAsset(
        "<beans xmlns=\"https://jakarta.ee/xml/ns/jakartaee\" version=\"4.0\""
            + " bean-discovery-mode=\"annotated\"/>");
  }

  private static File[] libraries() throws Exception {
    // These come directly from Failsafe's runtime classpath, including fresh reactor JARs
    // that have been packaged by verify but have never been installed in a Maven repository.
    var artifacts =
        List.of(
            RatchetOptions.class,
            JobStore.class,
            Logger.class,
            Class.forName("run.ratchet.store.sql.api.SqlJobStore"),
            Class.forName("run.ratchet.store.postgresql.PostgresqlJobStoreFactory"),
            Class.forName("run.ratchet.store.mysql.MysqlJobStoreFactory"));
    var jars = new ArrayList<File>();
    for (var artifact : artifacts) {
      var file = new File(artifact.getProtectionDomain().getCodeSource().getLocation().toURI());
      if (!file.isFile())
        throw new IllegalStateException(
            "Expected a packaged JAR for " + artifact.getName() + ": " + file);
      jars.add(file);
    }
    return jars.toArray(File[]::new);
  }

  @Test
  @OperateOnDeployment("war")
  void warRejectsBothDialects(@ArquillianResource @OperateOnDeployment("war") URL app)
      throws Exception {
    assertRejected(app, "/mixed-dialects-web/dialects");
  }

  @Test
  @OperateOnDeployment("ear")
  void earRejectsBothDialects(@ArquillianResource @OperateOnDeployment("ear") URL app)
      throws Exception {
    assertRejected(app, "/mixed-dialects-ear/dialects");
  }

  private static void assertRejected(URL base, String path) throws Exception {
    try (var in = base.toURI().resolve(path).toURL().openStream()) {
      String message = new String(in.readAllBytes(), StandardCharsets.UTF_8);
      assertTrue(message.contains("Ratchet requires exactly one SQL dialect"), message);
      assertTrue(message.contains("MysqlSqlDialectProvider"), message);
      assertTrue(message.contains("PostgresqlSqlDialectProvider"), message);
    }
  }
}
