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
package run.ratchet.architecture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.tngtech.archunit.core.importer.ClassFileImporter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import run.ratchet.architecture.ModuleHygieneArchitectureTest.Implementations;
import run.ratchet.coordinator.fixture.FixtureCoordinator;

class ReactorModulesTest {
  @Test
  void newCoordinatorRequiresTestDependencyAndCanOnlyUseCommon(@TempDir Path root)
      throws Exception {
    Files.writeString(
        root.resolve("pom.xml"),
        """
        <project><modules>
          <module>coordinators/ratchet-coordinator-common</module>
          <module>coordinators/ratchet-coordinator-jms</module>
          <module>coordinators/ratchet-coordinator-extra</module>
        </modules></project>
        """);
    coordinator(root, "common", "common");
    coordinator(root, "jms", "jms");
    coordinator(root, "extra", "fixture");
    var arch = Files.createDirectories(root.resolve("testing/ratchet-arch-tests"));
    Files.writeString(
        arch.resolve("pom.xml"),
        """
        <project><dependencies>
          <dependency><groupId>run.ratchet</groupId><artifactId>ratchet-coordinator-common</artifactId><scope>test</scope></dependency>
          <dependency><groupId>run.ratchet</groupId><artifactId>ratchet-coordinator-jms</artifactId><scope>test</scope></dependency>
        </dependencies></project>
        """);

    var model = ReactorModules.discover(root);
    assertEquals(List.of("ratchet-coordinator-extra"), model.missingDependencies());
    var rule = new Implementations("coordinator", model.coordinators()).isolationRule();
    var imported = new ClassFileImporter().importClasses(FixtureCoordinator.class);
    var violations = rule.evaluate(imported).getFailureReport().getDetails();
    assertEquals(1, violations.size(), violations.toString());
    assertTrue(
        violations.get(0).contains("ratchet-coordinator-extra) depends on ratchet-coordinator-jms"),
        violations.toString());
  }

  private static void coordinator(Path root, String suffix, String packageName) throws Exception {
    String artifact = "ratchet-coordinator-" + suffix;
    Path module = root.resolve("coordinators").resolve(artifact);
    Path source =
        Files.createDirectories(
            module.resolve("src/main/java/run/ratchet/coordinator").resolve(packageName));
    Files.createFile(source.resolve("Example.java"));
    Files.writeString(
        module.resolve("pom.xml"), "<project><artifactId>" + artifact + "</artifactId></project>");
  }
}
