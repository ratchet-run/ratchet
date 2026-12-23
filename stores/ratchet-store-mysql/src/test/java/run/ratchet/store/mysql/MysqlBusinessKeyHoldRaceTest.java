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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Instant;
import java.util.Locale;
import java.util.UUID;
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
                          waitForReleaseToBlockOrReturn(sessionId, returned);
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

  private static void waitForReleaseToBlockOrReturn(long sessionId, AtomicBoolean returned)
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
          if (rows.getInt(1) > 0) return;
        }
        // INNODB_TRX refreshes only after 100 ms without a read.
        Thread.sleep(250);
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
