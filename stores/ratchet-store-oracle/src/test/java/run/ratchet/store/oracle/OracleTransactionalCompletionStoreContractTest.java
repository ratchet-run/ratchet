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

import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.oracle.converter.UuidRawConverter;
import run.ratchet.store.spi.JobStore;
import run.ratchet.tck.store.AbstractTransactionalCompletionStoreContract;
import run.ratchet.tck.store.JdbcLockWait;

class OracleTransactionalCompletionStoreContractTest
    extends AbstractTransactionalCompletionStoreContract {

  private final OracleTestFixture fixture = new OracleTestFixture();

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

  @Override
  public void inOwnerTransaction(Runnable work) {
    fixture.runInTransaction(work);
  }

  @Override
  public boolean supportsOwnerTransaction() {
    return true;
  }

  @Override
  public Object ownerSessionId() {
    return fixture.currentSessionId("SELECT TO_NUMBER(SYS_CONTEXT('USERENV', 'SID')) FROM dual");
  }

  @Override
  public boolean awaitBlockedSession(Object waiter, Object holder, Duration timeout) {
    // The ratchet user cannot read v$session. The container gives SYSTEM the same password.
    var container = fixture.container();
    return JdbcLockWait.awaitBlockedSession(
        () ->
            DriverManager.getConnection(container.getJdbcUrl(), "system", container.getPassword()),
        "SELECT COUNT(*) FROM v$session WHERE sid = ? AND blocking_session = ?",
        timeout,
        ((Number) waiter).longValue(),
        ((Number) holder).longValue());
  }

  @Test
  void batchChildCompletionStatementCounts() {
    assertBatchChildStatementCounts(7, 7);
  }

  @Override
  public int countStoreStatements(Runnable work) {
    return fixture.countStoreStatements(work);
  }

  @Override
  public void inOwnerTransactionAtSnapshotIsolation(Runnable work) {
    fixture.runInTransaction(
        () -> {
          fixture.executeInCurrentTransaction("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE");
          work.run();
        });
  }

  @Override
  public boolean isSerializationFailure(Throwable t) {
    for (Throwable cause = t; cause != null; cause = cause.getCause()) {
      if (cause instanceof SQLException sql && sql.getErrorCode() == 8177) {
        return true;
      }
    }
    return false;
  }

  @Override
  public boolean queueRowUpdateLockRefused(UUID jobId) {
    try (var connection = fixture.openConnection()) {
      connection.setAutoCommit(false);
      try {
        try (var statement =
            connection.prepareStatement(
                "SELECT 1 FROM scheduler_job_queue WHERE job_id = ? FOR UPDATE NOWAIT")) {
          statement.setBytes(1, UuidRawConverter.toBytes(jobId));
          try (var rows = statement.executeQuery()) {
            if (!rows.next()) throw new IllegalStateException("Queue row missing: " + jobId);
            return false;
          }
        } catch (SQLException failure) {
          if (failure.getErrorCode() == 54) return true;
          throw failure;
        }
      } finally {
        connection.rollback();
      }
    } catch (SQLException failure) {
      throw new IllegalStateException("Queue-row lock probe failed for " + jobId, failure);
    }
  }
}
