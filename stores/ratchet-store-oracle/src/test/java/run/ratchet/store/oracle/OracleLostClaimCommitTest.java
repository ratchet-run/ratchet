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
package run.ratchet.store.oracle;

import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import run.ratchet.tck.store.JpaContainerFixture;
import run.ratchet.tck.store.sql.AbstractSqlLostClaimCommitTest;
import run.ratchet.tck.store.sql.CommitReplyRelay;

class OracleLostClaimCommitTest extends AbstractSqlLostClaimCommitTest {

  private static CommitReplyRelay relay;
  private final RelayedFixture fixture = new RelayedFixture();

  @Override
  protected JpaContainerFixture fixture() {
    return fixture;
  }

  @Override
  protected CommitReplyRelay relay() {
    return relay;
  }

  @AfterAll
  static void closeRelay() {
    if (relay != null) {
      relay.close();
      relay = null;
    }
  }

  private static class RelayedFixture extends OracleTestFixture {
    @Override
    protected String jdbcUrl(Object container) {
      if (relay == null) {
        relay = CommitReplyRelay.start(super.jdbcUrl(container));
      }
      return relay.jdbcUrl();
    }

    @Override
    protected Map<String, Object> jpaProperties() {
      var properties = new HashMap<>(super.jpaProperties());
      properties.put("hibernate.connection.oracle.net.disableOob", "true");
      return properties;
    }
  }
}
