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
package run.ratchet.quarkus.sql.deployment;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.quarkus.deployment.builditem.nativeimage.ReflectiveMethodBuildItem;
import jakarta.persistence.EntityManager;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import run.ratchet.store.schema.SqlDialectMetadata;

class RatchetSqlProcessorTest {

  @Test
  void missingDialectListsSupportedArtifacts() {
    var failure =
        assertThrows(
            IllegalStateException.class, () -> RatchetSqlProcessor.selectDialect(id -> false));
    assertEquals(
        "Ratchet requires exactly one SQL dialect; none found. Add one of [ratchet-store-mysql, ratchet-store-oracle, ratchet-store-postgresql, ratchet-store-sqlserver]",
        failure.getMessage());
  }

  @Test
  void conflictingDialectsListOnlyInstalledArtifacts() {
    var artifacts = List.of("ratchet-store-sqlserver", "ratchet-store-mysql");
    var failure =
        assertThrows(
            IllegalStateException.class,
            () -> RatchetSqlProcessor.selectDialect(artifacts::contains));
    assertEquals(
        "Ratchet requires exactly one SQL dialect; found [ratchet-store-mysql, ratchet-store-sqlserver]",
        failure.getMessage());
  }

  @Test
  void oneInstalledDialectIsSelected() {
    assertEquals(
        SqlDialectMetadata.ORACLE,
        RatchetSqlProcessor.selectDialect("ratchet-store-oracle"::equals));
  }

  @Test
  void registersTheActivePersistenceApiQueryFactoryMethodsForNative() throws Exception {
    List<ReflectiveMethodBuildItem> methods = new ArrayList<>();
    new RatchetSqlProcessor().jpaQueryFactories(methods::add);

    assertEquals(
        List.of(
            registration("createNativeQuery", String.class),
            registration("createNativeQuery", String.class, Class.class),
            registration("createQuery", String.class)),
        methods);
  }

  private static ReflectiveMethodBuildItem registration(String name, Class<?>... parameters)
      throws NoSuchMethodException {
    return new ReflectiveMethodBuildItem(EntityManager.class.getMethod(name, parameters));
  }
}
