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

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.tngtech.archunit.base.DescribedPredicate;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaMethodCall;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.lang.ArchRule;
import com.tngtech.archunit.lang.syntax.elements.GivenClassesConjunction;
import jakarta.persistence.EntityManager;
import jakarta.persistence.LockModeType;
import jakarta.persistence.Query;
import jakarta.persistence.criteria.CriteriaDelete;
import jakarta.persistence.criteria.CriteriaUpdate;
import java.util.List;
import org.junit.jupiter.api.Test;

@AnalyzeClasses(packages = "run.ratchet", importOptions = ImportOption.DoNotIncludeTests.class)
class StoreJpaWriteArchitectureTest {
  private static final String REASON =
      """
      Hibernate writes and locking reads bypass the MariaDB snapshot isolation hint \
      and can fail with error 1020\
      """;

  private static GivenClassesConjunction noSqlStoreClasses() {
    return noClasses()
        .that()
        .resideInAPackage("run.ratchet.store..")
        .and()
        .resideOutsideOfPackage("run.ratchet.store.mongodb..");
  }

  @ArchTest
  static final ArchRule noJpaWritesOrLocks =
      noSqlStoreClasses()
          .should()
          .callMethodWhere(
              DescribedPredicate.describe(
                  "call an EntityManager write or locking method",
                  StoreJpaWriteArchitectureTest::writesOrLocks))
          .because(REASON);

  private static boolean writesOrLocks(JavaMethodCall call) {
    if (!call.getTargetOwner().isAssignableTo(EntityManager.class)) {
      return false;
    }
    return switch (call.getTarget().getName()) {
      case "persist", "merge", "remove", "lock", "createNamedQuery" -> true;
      case "refresh", "find" ->
          call.getTarget().getRawParameterTypes().stream()
              .map(JavaClass::getName)
              .anyMatch(
                  name ->
                      name.equals(LockModeType.class.getName())
                          || name.equals("jakarta.persistence.LockOption")
                          || name.equals("[Ljakarta.persistence.LockOption;"));
      case "createQuery" -> {
        var parameters = call.getTarget().getRawParameterTypes();
        yield parameters.size() == 1 && parameters.get(0).isEquivalentTo(String.class)
            || parameters.stream()
                .anyMatch(
                    type ->
                        type.isAssignableTo(CriteriaUpdate.class)
                            || type.isAssignableTo(CriteriaDelete.class));
      }
      default -> false;
    };
  }

  @ArchTest
  static final ArchRule noQueryLocks =
      noSqlStoreClasses()
          .should()
          .callMethodWhere(
              DescribedPredicate.describe(
                  "call Query.setLockMode",
                  call ->
                      call.getTargetOwner().isAssignableTo(Query.class)
                          && call.getTarget().getName().equals("setLockMode")))
          .because(REASON);

  @ArchTest
  static final ArchRule noLockModeDependency =
      noSqlStoreClasses()
          .should()
          .dependOnClassesThat()
          .haveFullyQualifiedName(LockModeType.class.getName())
          .because(REASON);

  @Test
  void importsBothSqlStorePackages() {
    var imported =
        new ClassFileImporter()
            .withImportOption(new ImportOption.DoNotIncludeTests())
            .importPackages("run.ratchet.store");
    for (String name : List.of("run.ratchet.store.mysql", "run.ratchet.store.sql")) {
      assertTrue(
          imported.stream().anyMatch(type -> type.getPackageName().equals(name)),
          "No classes imported from " + name);
    }
  }
}
