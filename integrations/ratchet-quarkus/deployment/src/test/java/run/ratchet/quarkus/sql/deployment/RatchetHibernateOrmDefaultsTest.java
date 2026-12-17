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
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.smallrye.config.PropertiesConfigSource;
import io.smallrye.config.SmallRyeConfigBuilder;
import io.smallrye.config.SmallRyeConfigBuilderCustomizer;
import java.util.Map;
import java.util.Optional;
import java.util.ServiceLoader;
import org.junit.jupiter.api.Test;

class RatchetHibernateOrmDefaultsTest {

  @Test
  void discoversHibernateDefaultsThroughServiceLoader() {
    assertTrue(
        ServiceLoader.load(SmallRyeConfigBuilderCustomizer.class).stream()
            .map(ServiceLoader.Provider::type)
            .anyMatch(RatchetHibernateOrmDefaults.class::equals));
  }

  @Test
  void mappingFileDefaultIsScopedToRatchetPersistenceUnit() {
    var builder = new SmallRyeConfigBuilder();
    new RatchetHibernateOrmDefaults().configBuilder(builder);
    var config = builder.build();

    assertEquals(
        Optional.of("no-file"),
        config.getOptionalValue("quarkus.hibernate-orm.\"ratchet\".mapping-files", String.class));
    assertTrue(
        config.getOptionalValue("quarkus.hibernate-orm.mapping-files", String.class).isEmpty());
  }

  @Test
  void onlyQuarkusFourDefaultsRatchetToNoInitScript() {
    var builder = new SmallRyeConfigBuilder();
    new RatchetHibernateOrmDefaults().configBuilder(builder);
    var config = builder.build();

    var expected =
        RatchetJpaModelProcessor.SCHEMA_STRATEGY_PROPERTY.equals("schema-management.strategy")
            ? Optional.of("no-file")
            : Optional.empty();
    assertEquals(
        expected,
        config.getOptionalValue(
            "quarkus.hibernate-orm.\"ratchet\".data-management.init-script", String.class));
    assertTrue(
        config
            .getOptionalValue("quarkus.hibernate-orm.data-management.init-script", String.class)
            .isEmpty());
  }

  @Test
  void explicitRatchetInitScriptOverridesTheDefault() {
    String property = "quarkus.hibernate-orm.\"ratchet\".data-management.init-script";
    var builder = new SmallRyeConfigBuilder();
    new RatchetHibernateOrmDefaults().configBuilder(builder);
    var config =
        builder
            .withSources(
                new PropertiesConfigSource(Map.of(property, "ratchet-seed.sql"), "test", 100))
            .build();

    assertEquals("ratchet-seed.sql", config.getValue(property, String.class));
  }
}
