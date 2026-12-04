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
package run.ratchet.store.mysql;

import jakarta.persistence.EntityManager;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.store.spi.JobStore;
import run.ratchet.tck.store.sql.AbstractSqlAttemptIncrementMetricsTest;

class MysqlAttemptIncrementMetricsTest extends AbstractSqlAttemptIncrementMetricsTest {
  private final MysqlTestFixture fixture =
      new MysqlTestFixture() {
        @Override
        protected JobStore createStore(EntityManager em, MetricsCollector ignored) {
          return super.createStore(em, metrics());
        }
      };

  @Override
  protected MysqlTestFixture fixture() {
    return fixture;
  }

  @Override
  protected String readbackSql() {
    return "SELECT LAST_INSERT_ID()";
  }
}
