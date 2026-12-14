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
import run.ratchet.store.migration.SqlStoredKeyCheck;
import run.ratchet.store.spi.JobStore;
import run.ratchet.tck.store.AbstractUnicodeStringKeyStoreContract;

class SqlserverUnicodeStringKeyStoreContractTest extends AbstractUnicodeStringKeyStoreContract {

  private final SqlserverTestFixture fixture = new SqlserverTestFixture();

  @Test
  void nodeDeletionChecksTheCutoffAcrossTheWholeOwnerList() {
    verifyNodeDeletionCutoff();
  }

  @Test
  void mixedOwnerCleanupChecksExactKeysHeartbeatsAndLiveClaims() throws SQLException {
    try (var connection = fixture.openConnection()) {
      verifyMixedOwnerCleanup(connection);
    }
  }

  @Test
  void resetChecksExactOwnerAndFollowingClaimSequence() {
    verifyExactClaimReset();
  }

  @Test
  void paddedHeartbeatCannotRefreshAnotherNode() {
    verifyPaddedHeartbeatCollision();
  }

  @Test
  void cleanupChecksWhetherTheExactPermitOwnerIsAlive() throws SQLException {
    try (var connection = fixture.openConnection()) {
      verifyPaddedPermitOwners(connection);
    }
  }

  @Test
  void historicalNodeCleanupUsesTheStoredIdentity() throws SQLException {
    try (var connection = fixture.openConnection()) {
      verifyHistoricalNodeCleanup(connection);
    }
  }

  @Test
  void historicalLeaseRenewalAndReleaseUseTheStoredOwner() throws SQLException {
    try (var connection = fixture.openConnection()) {
      verifyHistoricalLeaseOwner(connection);
    }
  }

  @Test
  void historicalLeaseCleanupUsesTheStoredName() throws SQLException {
    try (var connection = fixture.openConnection()) {
      verifyHistoricalLeaseName(connection);
    }
  }

  @Test
  void historicalPermitAndHoldCleanupKeepsTheExactOwner() throws SQLException {
    try (var connection = fixture.openConnection()) {
      verifyHistoricalReferencesStayWithTheirOwner(connection);
    }
  }

  @Test
  void checksLegacyKeysBeforeStartup() {
    fixture.runInTransaction(
        () ->
            fixture.executeInCurrentTransaction(
                "UPDATE ratchet_upgrade_check SET completed=0 WHERE check_name='strip-stored-keys-v1'"));
    verifyStoredKeyPreflight(
        value -> {
          try (var c = fixture.openConnection();
              var update =
                  c.prepareStatement(
                      "UPDATE scheduler_lock SET owner_node = ? WHERE lock_name = 'gate'")) {
            update.setString(1, value);
            update.executeUpdate();
          } catch (SQLException ex) {
            throw new AssertionError(ex);
          }
        },
        () -> {
          try (var c = fixture.openConnection()) {
            SqlStoredKeyCheck.validatePreviousRelease(c, SqlStoredKeyCheck.Dialect.SQLSERVER);
          } catch (SQLException ex) {
            throw new AssertionError(ex);
          }
        });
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
