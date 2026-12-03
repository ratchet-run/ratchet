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
package run.ratchet.store.postgresql;

import jakarta.persistence.EntityManager;
import run.ratchet.api.RatchetOptions;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.store.sql.api.SqlJobStore;
import run.ratchet.store.sql.api.SqlJobStoreImpl;

/** Creates a PostgreSQL store around an application-managed {@link EntityManager}. */
public final class PostgresqlJobStoreFactory {

  private PostgresqlJobStoreFactory() {}

  /**
   * Creates and initializes a PostgreSQL store using the supplied transaction-aware entity manager.
   *
   * <p>The returned composite advertises the mandatory {@code JobStore} contract and every
   * PostgreSQL optional store capability. Transaction annotations remain on its implementation so
   * the hosting container can apply its transaction interceptor or proxy.
   */
  public static SqlJobStore create(
      EntityManager entityManager, RatchetOptions options, MetricsCollector metricsCollector) {
    return SqlJobStoreImpl.create(
        entityManager, options, metricsCollector, PostgresqlSqlDialectProvider.class);
  }
}
