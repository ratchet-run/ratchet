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
package run.ratchet.store.sqlserver;

import java.sql.SQLException;
import org.junit.jupiter.api.Test;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.sql.SqlDialectCodec;
import run.ratchet.tck.store.AbstractJobBulkStoreContract;

class SqlserverJobBulkStoreContractTest extends AbstractJobBulkStoreContract {

  private final SqlserverTestFixture fixture = new SqlserverTestFixture();

  @Test
  void orphanRecoveryDoesNotAliasPaddedOwners() throws SQLException {
    try (var connection = fixture.openConnection()) {
      verifyPaddedOwnersInOrphanRecovery(connection, SqlDialectCodec::binaryUuid);
    }
  }

  @Override
  public JobStore store() {
    return fixture.store();
  }

  @Override
  public JobEntity newPendingJob() {
    return fixture.newPendingJob();
  }

  @Override
  public JobEntity newBatchParentJob() {
    return fixture.newBatchParentJob();
  }

  @Override
  public void cleanupStore() {
    fixture.cleanupStore();
  }
}
