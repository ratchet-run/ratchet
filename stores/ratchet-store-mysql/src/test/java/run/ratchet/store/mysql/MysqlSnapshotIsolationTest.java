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

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import jakarta.persistence.EntityManager;
import jakarta.persistence.PersistenceException;
import java.sql.SQLException;
import org.junit.jupiter.api.Test;
import run.ratchet.spi.MetricsCollector;

class MysqlSnapshotIsolationTest {
  @Test
  void recognizesWrappedUnknownSnapshotVariable() {
    assertTrue(
        MysqlSnapshotIsolation.isUnknownVariable(failure(1193, "innodb_snapshot_isolation")));
  }

  @Test
  void ignoresOtherVariables() {
    assertFalse(MysqlSnapshotIsolation.isUnknownVariable(failure(1193, "tx_isolation")));
  }

  @Test
  void ignoresOtherCodes() {
    assertFalse(
        MysqlSnapshotIsolation.isUnknownVariable(failure(1020, "innodb_snapshot_isolation")));
  }

  @Test
  void rejectedHintIsNotTransient() {
    var context =
        new MysqlStoreContext(mock(EntityManager.class), mock(MetricsCollector.class), 15, true);
    var error = failure(1193, "innodb_snapshot_isolation");
    assertSame(error, context.translateTransientStoreException("claim", error));
  }

  private static PersistenceException failure(int code, String variable) {
    return new PersistenceException(
        new SQLException("Unknown system variable '" + variable + "'", "HY000", code));
  }
}
