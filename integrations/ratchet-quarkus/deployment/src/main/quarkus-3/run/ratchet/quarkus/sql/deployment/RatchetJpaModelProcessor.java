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

import io.quarkus.deployment.annotations.BuildProducer;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.hibernate.orm.deployment.JpaModelPersistenceUnitContributionBuildItem;
import io.quarkus.hibernate.orm.deployment.spi.AdditionalJpaModelBuildItem;
import java.util.List;
import java.util.Map;
import run.ratchet.quarkus.sql.runtime.QuarkusRatchetEntityManagerProvider;
import run.ratchet.store.schema.RatchetJpaModel;

/** Adds Ratchet's model to the named persistence unit for Quarkus 3. */
class RatchetJpaModelProcessor {

  static final String SCHEMA_STRATEGY_PROPERTY = "database.generation";
  static final Map<String, String> DATA_MANAGEMENT_DEFAULTS = Map.of();

  /**
   * Contributes Ratchet's model to the named Ratchet persistence unit only. Build time config
   * defaults in {@link RatchetHibernateOrmDefaults} disable XML mappings for that unit, while the
   * core extension descriptor removes Ratchet's default-named mapping before Quarkus constructs the
   * augmentation classloader. The application's own mapping resources remain available to its
   * default persistence unit.
   */
  @BuildStep
  void ratchetJpaModel(
      BuildProducer<AdditionalJpaModelBuildItem> additionalJpaModels,
      BuildProducer<JpaModelPersistenceUnitContributionBuildItem> persistenceUnitContributions) {
    RatchetJpaModel.ENTITY_CLASS_NAMES.forEach(
        className -> additionalJpaModels.produce(new AdditionalJpaModelBuildItem(className)));

    persistenceUnitContributions.produce(
        new JpaModelPersistenceUnitContributionBuildItem(
            QuarkusRatchetEntityManagerProvider.PERSISTENCE_UNIT_NAME,
            null,
            RatchetJpaModel.ENTITY_CLASS_NAMES,
            List.of("no-file")));
  }
}
