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

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Instant;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import run.ratchet.store.mysql.converter.UuidByteArrayConverter;
import run.ratchet.tck.store.JpaContainerFixture;
import run.ratchet.tck.store.JpaContainerFixture.NativeQueryEvent;
import run.ratchet.tck.store.sql.AbstractSqlBusinessKeyHoldRaceTest;

class MysqlBusinessKeyHoldRaceTest extends AbstractSqlBusinessKeyHoldRaceTest {

  private final MysqlTestFixture fixture = new MysqlTestFixture();

  @Override
  protected JpaContainerFixture fixture() {
    return fixture;
  }

  @Test
  void releaseDoesNotDeadlockWithAnInsertThatReusesTheDeletedHold() throws Exception {
    // An insert that reuses a deleted row before purge removes it takes a shared lock, then
    // an exclusive lock. A release that read the hold before a sweep deleted it must not
    // queue an exclusive lock between the two.
    var store = fixture.store();
    String key = "reused-hold-" + UUID.randomUUID();
    var job = fixture.newPendingJob();
    job.setBusinessKey(key);
    store.create(job);
    var id = job.getId();
    var claimed = store.claimNextBatch(1, "reused-hold-node");
    assertEquals(1, claimed.size());
    assertEquals(id, claimed.get(0).getId());
    long claimSeq = claimed.get(0).getClaimSeq();
    assertTrue(store.cancelRunningJob(id, Instant.now().plusSeconds(3600)));

    try (var inserter = fixture.openConnection()) {
      inserter.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
      inserter.setAutoCommit(false);
      if (MysqlTestFixture.MARIADB) {
        // As the store's statements do, lock the latest row instead of failing with error 1020
        // where MariaDB enforces snapshot isolation.
        try (var statement = inserter.createStatement()) {
          statement.execute("SET SESSION innodb_snapshot_isolation = OFF");
        }
      }
      var executor = Executors.newSingleThreadExecutor();
      try {
        // Keep the deleted row visible to this snapshot so purge cannot remove it.
        try (var statement = inserter.createStatement();
            var rows =
                statement.executeQuery("SELECT COUNT(*) FROM scheduler_business_key_reservation")) {
          assertTrue(rows.next());
          assertEquals(1, rows.getInt(1));
        }

        var failures = new CopyOnWriteArrayList<String>();
        fixture.observeTransientFailures((method, failure) -> failures.add(method));
        Thread caller = Thread.currentThread();
        var fired = new AtomicBoolean();
        var returned = new AtomicBoolean();
        var insert = new AtomicReference<Future<Integer>>();
        fixture.observeNativeQueries(
            (sql, event) -> {
              if (Thread.currentThread() == caller
                  && isUnlockedHoldRead(sql, event)
                  && fired.compareAndSet(false, true)) {
                long sessionId = fixture.currentSessionId("SELECT CONNECTION_ID()");
                try {
                  sweepAndLockDeletedHold(inserter, key);
                } catch (SQLException e) {
                  throw new AssertionError(e);
                }
                insert.set(
                    executor.submit(
                        () -> {
                          waitForLockWaitOrReturn(sessionId, returned);
                          return insertReservation(inserter, key);
                        }));
              }
            });

        boolean released = store.releaseBusinessKeyHold(id, claimSeq);
        returned.set(true);
        assertFalse(released);
        assertTrue(fired.get(), "The unlocked hold read must trigger the insert");
        assertEquals(1, insert.get().get(30, TimeUnit.SECONDS));
        assertTrue(failures.isEmpty(), "Transient store failures: " + failures);
      } finally {
        fixture.observeNativeQueries((sql, event) -> {});
        fixture.observeTransientFailures((method, failure) -> {});
        executor.shutdownNow();
        try {
          assertTrue(executor.awaitTermination(30, TimeUnit.SECONDS));
        } finally {
          if (!inserter.isClosed()) {
            inserter.rollback();
          }
        }
      }
    }
  }

  @Test
  void releaseWaitsForATransactionThatLocksTheLiveHold() throws Exception {
    // The release skips a hold that another transaction has locked, then reads it again under a
    // shared lock. That read waits for the other transaction, so the live hold is still deleted.
    var store = fixture.store();
    String key = "locked-hold-" + UUID.randomUUID();
    var job = fixture.newPendingJob();
    job.setBusinessKey(key);
    store.create(job);
    var id = job.getId();
    var claimed = store.claimNextBatch(1, "locked-hold-node");
    assertEquals(1, claimed.size());
    assertEquals(id, claimed.get(0).getId());
    long claimSeq = claimed.get(0).getClaimSeq();
    assertTrue(store.cancelRunningJob(id, Instant.now().plusSeconds(3600)));

    try (var locker = fixture.openConnection()) {
      locker.setAutoCommit(false);
      try (var lock =
          locker.prepareStatement(
              """
              SELECT business_key FROM scheduler_business_key_reservation
              WHERE business_key = ? FOR UPDATE
              """)) {
        lock.setString(1, key);
        try (var rows = lock.executeQuery()) {
          assertTrue(rows.next());
        }
      }
      var executor = Executors.newSingleThreadExecutor();
      try {
        var sessionId = new CompletableFuture<Long>();
        var returned = new AtomicBoolean();
        fixture.observeNativeQueries(
            (sql, event) -> {
              if (isUnlockedHoldRead(sql, event) && !sessionId.isDone()) {
                sessionId.complete(fixture.currentSessionId("SELECT CONNECTION_ID()"));
              }
            });
        Future<Boolean> release =
            executor.submit(
                () -> {
                  try {
                    return store.releaseBusinessKeyHold(id, claimSeq);
                  } finally {
                    returned.set(true);
                  }
                });
        assertTrue(
            waitForLockWaitOrReturn(sessionId.get(30, TimeUnit.SECONDS), returned),
            "The release must wait for the transaction that locks the hold");
        locker.commit();
        assertTrue(release.get(30, TimeUnit.SECONDS));
        assertEquals(0, countReservations(key));
      } finally {
        fixture.observeNativeQueries((sql, event) -> {});
        // Release the row lock first, so a blocked release can finish.
        try {
          if (!locker.isClosed()) {
            locker.rollback();
          }
        } finally {
          executor.shutdownNow();
          assertTrue(executor.awaitTermination(30, TimeUnit.SECONDS));
        }
      }
    }
  }

  @Test
  void releaseDoesNotDeadlockWithADeleteOfTheHeldJob() throws Exception {
    // A delete locks the job row, then the hold through the owner index. The release locks the job
    // row first, so the delete waits for it. Otherwise the release's delete of the hold waits for
    // the owner index while the delete waits for the hold, and the two deadlock.
    var store = fixture.store();
    String key = "deleted-hold-" + UUID.randomUUID();
    var job = fixture.newPendingJob();
    job.setBusinessKey(key);
    store.create(job);
    var id = job.getId();
    var claimed = store.claimNextBatch(1, "deleted-hold-node");
    assertEquals(1, claimed.size());
    assertEquals(id, claimed.get(0).getId());
    long claimSeq = claimed.get(0).getClaimSeq();
    assertTrue(store.cancelRunningJob(id, Instant.now().plusSeconds(3600)));

    var executor = Executors.newSingleThreadExecutor();
    try {
      var failures = new CopyOnWriteArrayList<String>();
      fixture.observeTransientFailures((method, failure) -> failures.add(method));
      Thread caller = Thread.currentThread();
      var deleteThread = new AtomicReference<Thread>();
      var sessionId = new CompletableFuture<Long>();
      var fired = new AtomicBoolean();
      var returned = new AtomicBoolean();
      var delete = new AtomicReference<Future<String>>();
      fixture.observeNativeQueries(
          (sql, event) -> {
            if (Thread.currentThread() == deleteThread.get()
                && event.completed()
                && !sessionId.isDone()) {
              sessionId.complete(fixture.currentSessionId("SELECT CONNECTION_ID()"));
            }
            if (Thread.currentThread() == caller
                && isReleaseLockRead(sql, event)
                && fired.compareAndSet(false, true)) {
              delete.set(
                  executor.submit(
                      () -> {
                        deleteThread.set(Thread.currentThread());
                        try {
                          store.delete(id);
                          return "deleted";
                        } catch (IllegalStateException e) {
                          return "refused";
                        } finally {
                          returned.set(true);
                        }
                      }));
              boolean blocked =
                  assertDoesNotThrow(
                      () -> waitForLockWaitOrReturn(sessionId.get(30, TimeUnit.SECONDS), returned));
              assertTrue(blocked, "The delete must wait for the release");
            }
          });

      assertTrue(store.releaseBusinessKeyHold(id, claimSeq));
      assertTrue(fired.get(), "The locking hold read must trigger the delete");
      assertEquals("deleted", delete.get().get(30, TimeUnit.SECONDS));
      assertEquals(0, countReservations(key));
      assertTrue(failures.isEmpty(), "Transient store failures: " + failures);
    } finally {
      fixture.observeNativeQueries((sql, event) -> {});
      fixture.observeTransientFailures((method, failure) -> {});
      executor.shutdownNow();
      assertTrue(executor.awaitTermination(30, TimeUnit.SECONDS));
    }
  }

  private static boolean isReleaseLockRead(String sql, NativeQueryEvent event) {
    if (!event.completed() || !event.operation().equals("getResultList")) return false;
    String normalized = sql.replaceAll("\\s+", " ").trim().toUpperCase(Locale.ROOT);
    return normalized.startsWith(
            "SELECT 1 FROM SCHEDULER_BUSINESS_KEY_RESERVATION FORCE INDEX (PRIMARY)")
        && normalized.contains("FOR UPDATE SKIP LOCKED");
  }

  private static boolean isUnlockedHoldRead(String sql, NativeQueryEvent event) {
    if (!event.completed() || !event.operation().equals("getResultList")) return false;
    String normalized = sql.replaceAll("\\s+", " ").trim().toUpperCase(Locale.ROOT);
    return normalized.startsWith(
            "SELECT BUSINESS_KEY FROM SCHEDULER_BUSINESS_KEY_RESERVATION WHERE OWNER_JOB_ID = ?")
        && !normalized.contains("LOCK IN SHARE MODE")
        && !normalized.contains("FOR UPDATE");
  }

  private void sweepAndLockDeletedHold(Connection inserter, String key) throws SQLException {
    try (var sweep = fixture.openConnection();
        var delete =
            sweep.prepareStatement(
                "DELETE FROM scheduler_business_key_reservation WHERE business_key = ?")) {
      delete.setString(1, key);
      assertEquals(1, delete.executeUpdate());
    }
    try (var lock =
        inserter.prepareStatement(
            """
            SELECT business_key FROM scheduler_business_key_reservation
            WHERE business_key = ? LOCK IN SHARE MODE
            """)) {
      lock.setString(1, key);
      try (var rows = lock.executeQuery()) {
        assertFalse(rows.next());
      }
    }
  }

  // True once the session waits for a row lock. False if the call returns or 10 seconds pass first.
  private static boolean waitForLockWaitOrReturn(long sessionId, AtomicBoolean returned)
      throws SQLException, InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    try (var root =
            DriverManager.getConnection(
                MysqlTestFixture.jdbcUrl(), "root", MysqlTestFixture.password());
        var query =
            root.prepareStatement(
                """
                SELECT COUNT(*) FROM information_schema.INNODB_TRX
                WHERE trx_mysql_thread_id = ? AND trx_state = 'LOCK WAIT'
                """)) {
      query.setLong(1, sessionId);
      while (!returned.get() && System.nanoTime() < deadline) {
        try (var rows = query.executeQuery()) {
          assertTrue(rows.next());
          if (rows.getInt(1) > 0) return true;
        }
        // INNODB_TRX refreshes only after 100 ms without a read.
        Thread.sleep(250);
      }
    }
    return false;
  }

  private int countReservations(String key) throws SQLException {
    try (var connection = fixture.openConnection();
        var count =
            connection.prepareStatement(
                "SELECT COUNT(*) FROM scheduler_business_key_reservation WHERE business_key = ?")) {
      count.setString(1, key);
      try (var rows = count.executeQuery()) {
        assertTrue(rows.next());
        return rows.getInt(1);
      }
    }
  }

  private static int insertReservation(Connection inserter, String key) throws SQLException {
    try (var insert =
        inserter.prepareStatement(
            """
            INSERT IGNORE INTO scheduler_business_key_reservation
              (business_key, owner_job_id, owner_table, reserved_at)
            VALUES (?, ?, 'QUEUE', NOW(3))
            """)) {
      insert.setString(1, key);
      insert.setBytes(2, UuidByteArrayConverter.toBytes(UUID.randomUUID()));
      int count = insert.executeUpdate();
      inserter.commit();
      return count;
    }
  }
}
