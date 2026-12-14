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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.migration.SchemaMigrationException;
import run.ratchet.store.migration.SqlStoredKeyCheck;
import run.ratchet.store.spi.JobStore;
import run.ratchet.tck.store.AbstractUnicodeStringKeyStoreContract;

class OracleUnicodeStringKeyStoreContractTest extends AbstractUnicodeStringKeyStoreContract {

  private final OracleTestFixture fixture = new OracleTestFixture();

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
  void startupRejectsAnUnsupportedDatabaseCharacterSet() throws SQLException {
    // Shadow the public dictionary synonym in the isolated fixture schema.
    try (var c = fixture.openConnection();
        var statement = c.createStatement()) {
      statement.execute(
          "CREATE TABLE nls_database_parameters AS SELECT 'NLS_CHARACTERSET' parameter, 'WE8MSWIN1252' value FROM dual");
      try {
        var failure =
            assertThrows(SchemaMigrationException.class, () -> store().validateStoredKeys());
        assertTrue(failure.getMessage().contains("require AL32UTF8"));
        assertTrue(failure.getMessage().contains("WE8MSWIN1252"));
      } finally {
        statement.execute("DROP TABLE nls_database_parameters PURGE");
      }
    }
  }

  @Test
  void bindsFullWidthUnicodeNodeIdsAndLockNames() {
    String node = "界".repeat(64);
    String other = "🚀".repeat(32);
    String lock = "鎖".repeat(128);
    var ttl = Duration.ofMinutes(1);
    store().upsertHeartbeat(node, Instant.now());
    store().upsertHeartbeat(other, Instant.now());
    assertEquals(node, store().findNodeById(node).orElseThrow().getId());
    assertEquals(other, store().findNodeById(other).orElseThrow().getId());
    assertTrue(lockStore().tryLock(lock, ttl, node));
    assertFalse(lockStore().tryLock(lock, ttl, other));
    lockStore().unlock(lock, node);
    assertTrue(lockStore().tryLock(lock, ttl, other));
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
            SqlStoredKeyCheck.validatePreviousRelease(c, SqlStoredKeyCheck.Dialect.ORACLE);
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
