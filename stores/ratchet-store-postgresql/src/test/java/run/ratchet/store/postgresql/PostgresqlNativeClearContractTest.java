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

import java.util.HashMap;
import java.util.Map;
import org.hibernate.cfg.AvailableSettings;
import org.hibernate.resource.jdbc.spi.StatementInspector;
import run.ratchet.tck.store.AbstractJpaNativeClearContract;
import run.ratchet.tck.store.JpaContainerFixture;

class PostgresqlNativeClearContractTest extends AbstractJpaNativeClearContract {
  private final JpaContainerFixture fixture =
      new PostgresqlTestFixture() {
        {
          executeNativeSql(
              "CREATE TABLE IF NOT EXISTS ratchet_tck_clear_witness"
                  + " (id BIGINT PRIMARY KEY, label VARCHAR(32) NOT NULL)");
        }

        @Override
        protected String persistenceUnitName() {
          return "ratchet-postgresql-native-clear";
        }

        @Override
        protected Map<String, Object> jpaProperties() {
          var settings = new HashMap<>(super.jpaProperties());
          settings.put(
              AvailableSettings.STATEMENT_INSPECTOR,
              (StatementInspector) AbstractJpaNativeClearContract::recordSql);
          return settings;
        }
      };

  @Override
  protected JpaContainerFixture fixture() {
    return fixture;
  }
}
