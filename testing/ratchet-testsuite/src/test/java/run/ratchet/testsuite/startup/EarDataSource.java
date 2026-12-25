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

import static run.ratchet.testsuite.util.DataSourceResources.dataSourceClassName;
import static run.ratchet.testsuite.util.DataSourceResources.xml;

import jakarta.annotation.sql.DataSourceDefinition;
import java.io.IOException;
import java.util.Map;
import org.jboss.shrinkwrap.api.ShrinkWrap;
import org.jboss.shrinkwrap.api.asset.ByteArrayAsset;
import org.jboss.shrinkwrap.api.asset.EmptyAsset;
import org.jboss.shrinkwrap.api.spec.EnterpriseArchive;
import org.jboss.shrinkwrap.api.spec.WebArchive;
import org.objectweb.asm.ClassReader;
import org.objectweb.asm.ClassWriter;
import org.objectweb.asm.Type;
import org.objectweb.asm.tree.ClassNode;
import run.ratchet.testsuite.infra.JdbcContainerExtension;
import run.ratchet.testsuite.infra.JdbcDatabaseConfig;

enum EarDataSource {
  APPLICATION_XML,
  ANNOTATION,
  SERVER;

  private static final String LOCAL = "java:app/jdbc/RatchetDS";
  static final String GLOBAL = "jdbc/RatchetEarDS";

  EnterpriseArchive archive(StartupDeployment app) throws IOException {
    var config = JdbcContainerExtension.getConfig();
    var ear =
        app.earLibraries(
            this == SERVER ? GLOBAL : LOCAL,
            Map.of("ratchet.lifecycle.shutdown-timeout", "PT2S"),
            UndeployReleaseJob.class);
    var war =
        ShrinkWrap.create(WebArchive.class, app.name() + ".war")
            .addAsWebInfResource(EmptyAsset.INSTANCE, "beans.xml");
    if (this == ANNOTATION) {
      war.addAsResource(
          new ByteArrayAsset(annotatedServlet(config)),
          Type.getInternalName(UndeployReleaseServlet.class) + ".class");
    } else {
      war.addClass(UndeployReleaseServlet.class);
    }
    ear.addAsModule(war);
    String module =
        """
        <module><web><web-uri>%1$s.war</web-uri><context-root>/%1$s</context-root></web></module>
        """
            .formatted(app.name());
    return StartupDeployment.describe(
        ear, module + (this == APPLICATION_XML ? descriptor(config) : ""));
  }

  static String url(JdbcDatabaseConfig config) {
    return config.dbType().equals("mysql")
        ? config.url() + "&sslMode=DISABLED&allowPublicKeyRetrieval=true"
        : config.url();
  }

  private static String descriptor(JdbcDatabaseConfig config) {
    return """
    <data-source>
      <name>%s</name>
      <class-name>%s</class-name>
      <url>%s</url>
      <user>%s</user>
      <password>%s</password>
    </data-source>
    """
        .formatted(
            LOCAL,
            dataSourceClassName(config.dbType()),
            xml(url(config)),
            xml(config.username()),
            xml(config.password()));
  }

  // Annotation values must be constants. The database port is known only at deployment time.
  private static byte[] annotatedServlet(JdbcDatabaseConfig config) throws IOException {
    var servlet = new ClassNode();
    try (var source =
        UndeployReleaseServlet.class.getResourceAsStream("UndeployReleaseServlet.class")) {
      new ClassReader(source).accept(servlet, 0);
    }
    var definition = servlet.visitAnnotation(Type.getDescriptor(DataSourceDefinition.class), true);
    definition.visit("name", LOCAL);
    definition.visit("className", dataSourceClassName(config.dbType()));
    definition.visit("url", url(config));
    definition.visit("user", config.username());
    definition.visit("password", config.password());
    definition.visitEnd();
    var writer = new ClassWriter(0);
    servlet.accept(writer);
    return writer.toByteArray();
  }
}
