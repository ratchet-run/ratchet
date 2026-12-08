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
package run.ratchet.store.sql;

import jakarta.persistence.EntityManager;
import java.util.List;
import java.util.function.Consumer;
import run.ratchet.api.RatchetOptions;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.store.dto.JobCompletionPlan;
import run.ratchet.store.entity.JobEntity;

/** Internal bootstrap and statements supplied by exactly one installed SQL dialect. */
public interface SqlDialectProvider {
  SqlDialectCodec codec();

  void checkIsolation(EntityManager em, RatchetOptions options);

  void validateStoredKeys(EntityManager em);

  default void writeDependencyPayload(
      EntityManager em, JobCompletionPlan.DependencyTransition dependency) {
    SqlJobCompletion.writeDependencyPayload(em, dependency, codec());
  }

  SqlOperations operations(
      EntityManager em,
      RatchetOptions options,
      MetricsCollector metricsCollector,
      Consumer<List<JobEntity>> insertChildren);
}
