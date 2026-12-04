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

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.hibernate.cfg.AvailableSettings;
import org.hibernate.resource.jdbc.spi.StatementInspector;
import org.junit.jupiter.api.Test;
import run.ratchet.tck.store.AbstractJpaNativeClearContract;
import run.ratchet.tck.store.JpaContainerFixture;

class MysqlNativeClearContractTest extends AbstractJpaNativeClearContract {
  private final JpaContainerFixture fixture =
      new MysqlTestFixture() {
        {
          executeNativeSql(
              "CREATE TABLE IF NOT EXISTS ratchet_tck_clear_witness"
                  + " (id BIGINT PRIMARY KEY, label VARCHAR(32) NOT NULL)");
        }

        @Override
        protected String persistenceUnitName() {
          return "ratchet-mysql-native-clear";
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

  @Test
  void bulkInsertFlushesSharedAutoStateBeforeTheFirstWrite() {
    var store = fixture.store();
    var job = fixture.newPendingJob();
    job.setBusinessKey("shared-clear-bulk");
    verifyAutoFlushBefore(
        "insert into scheduler_business_key_reservation", () -> store.bulkInsert(List.of(job)));
    assertTrue(store.findById(job.getId()).isPresent());
  }
}
