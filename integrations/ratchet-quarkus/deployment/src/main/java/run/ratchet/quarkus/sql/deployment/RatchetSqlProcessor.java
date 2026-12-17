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

import io.quarkus.arc.deployment.AdditionalBeanBuildItem;
import io.quarkus.arc.deployment.ExcludedTypeBuildItem;
import io.quarkus.deployment.annotations.BuildProducer;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.builditem.IndexDependencyBuildItem;
import io.quarkus.deployment.builditem.nativeimage.NativeImageResourcePatternsBuildItem;
import io.quarkus.deployment.builditem.nativeimage.ReflectiveClassBuildItem;
import io.quarkus.deployment.builditem.nativeimage.ReflectiveMethodBuildItem;
import io.quarkus.deployment.builditem.nativeimage.ServiceProviderBuildItem;
import io.quarkus.deployment.pkg.builditem.CurateOutcomeBuildItem;
import io.quarkus.maven.dependency.ResolvedDependency;
import jakarta.persistence.EntityManager;
import java.util.Arrays;
import java.util.function.Predicate;
import run.ratchet.quarkus.sql.runtime.QuarkusRatchetEntityManagerProvider;
import run.ratchet.store.schema.SqlDialectMetadata;

/** Hibernate-backed SQL flavor wiring for the existing {@code ratchet-quarkus} artifact. */
class RatchetSqlProcessor {

  private static final String RATCHET_GROUP_ID = "run.ratchet";
  private static final String SCHEMA_MIGRATION_LIFECYCLE_HOOK =
      "run.ratchet.store.migration.SchemaMigrationLifecycleHook";

  /** Registers SQL-flavor beans only for the Hibernate-backed extension. */
  @BuildStep
  AdditionalBeanBuildItem beans() {
    return AdditionalBeanBuildItem.builder()
        .addBeanClass(QuarkusRatchetEntityManagerProvider.class)
        .addBeanClass(SCHEMA_MIGRATION_LIFECYCLE_HOOK)
        .setUnremovable()
        .build();
  }

  /**
   * Make ArC discover the active SQL store's dialect bean. Applications choose the concrete {@code
   * ratchet-store-*} dependency, so only index/register artifacts already present.
   */
  @BuildStep
  void sqlStoreBeans(
      CurateOutcomeBuildItem curateOutcome,
      BuildProducer<IndexDependencyBuildItem> indexes,
      BuildProducer<AdditionalBeanBuildItem> beans,
      BuildProducer<ExcludedTypeBuildItem> excludedTypes,
      BuildProducer<ServiceProviderBuildItem> providers) {
    var store = selectDialect(artifact -> hasDependency(curateOutcome, artifact));
    indexes.produce(new IndexDependencyBuildItem(RATCHET_GROUP_ID, "ratchet-store-sql"));
    indexes.produce(new IndexDependencyBuildItem(RATCHET_GROUP_ID, store.artifactId()));
    excludedTypes.produce(
        new ExcludedTypeBuildItem("run.ratchet.store.sql.api.SqlEntityManagerProvider"));
    providers.produce(
        new ServiceProviderBuildItem(
            "run.ratchet.store.sql.SqlStoreBootstrap", store.providerClassName()));
    beans.produce(
        AdditionalBeanBuildItem.builder()
            .addBeanClass(store.migrationDialectClassName())
            .setUnremovable()
            .build());
  }

  /** Include bundled schema migrations for {@code ratchet.schema.auto-migrate} in native images. */
  @BuildStep
  NativeImageResourcePatternsBuildItem migrationResources() {
    return NativeImageResourcePatternsBuildItem.builder().includeGlob("ddl/migrations/**").build();
  }

  /** UuidV7EntityListener is instantiated by Hibernate via reflection. */
  @BuildStep
  void hibernateNativeMetadata(BuildProducer<ReflectiveClassBuildItem> reflective) {
    reflective.produce(
        ReflectiveClassBuildItem.builder("run.ratchet.store.id.UuidV7EntityListener")
            .constructors(true)
            .methods(true)
            .fields(true)
            .build());
  }

  @BuildStep
  void jpaQueryFactories(BuildProducer<ReflectiveMethodBuildItem> reflective)
      throws NoSuchMethodException {
    reflective.produce(
        new ReflectiveMethodBuildItem(
            EntityManager.class.getMethod("createNativeQuery", String.class)));
    reflective.produce(
        new ReflectiveMethodBuildItem(
            EntityManager.class.getMethod("createNativeQuery", String.class, Class.class)));
    reflective.produce(
        new ReflectiveMethodBuildItem(EntityManager.class.getMethod("createQuery", String.class)));
  }

  static SqlDialectMetadata selectDialect(Predicate<String> hasArtifact) {
    var supported = Arrays.asList(SqlDialectMetadata.values());
    var installed =
        supported.stream().filter(store -> hasArtifact.test(store.artifactId())).toList();
    if (installed.size() == 1) return installed.get(0);
    var choices = installed.isEmpty() ? supported : installed;
    throw new IllegalStateException(
        "Ratchet requires exactly one SQL dialect; "
            + (installed.isEmpty() ? "none found. Add one of " : "found ")
            + choices.stream().map(SqlDialectMetadata::artifactId).sorted().toList());
  }

  private static boolean hasDependency(CurateOutcomeBuildItem curateOutcome, String artifactId) {
    for (ResolvedDependency dependency :
        curateOutcome.getApplicationModel().getRuntimeDependencies()) {
      if (RATCHET_GROUP_ID.equals(dependency.getGroupId())
          && artifactId.equals(dependency.getArtifactId())) {
        return true;
      }
    }
    return false;
  }
}
