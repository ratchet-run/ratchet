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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import run.ratchet.store.spi.JobPropertyStore;
import run.ratchet.tck.store.JdbcLockWait;

class OracleJobPropertyWriterTest {

  private static final String PROPERTY = "write.key";
  private static final String FOLLOW_UP = "write.follow-up";
  private static final Duration LOCK_WAIT = Duration.ofSeconds(12);
  private static final String SESSION_ID =
      "SELECT TO_NUMBER(SYS_CONTEXT('USERENV', 'SID')) FROM dual";

  private final OracleTestFixture fixture = new OracleTestFixture();

  @BeforeEach
  @AfterEach
  void cleanup() {
    fixture.cleanupStore();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void overlappingFirstWriteCanReplaceAndCommitTheCaller(boolean rollbackHolder) throws Exception {
    UUID id = createJob();
    var properties = properties();
    assertTrue(properties.getProperty(id, PROPERTY).isEmpty());

    var holderSession = new CompletableFuture<Long>();
    var waiterSession = new CompletableFuture<Long>();
    var releaseHolder = new CountDownLatch(1);
    var workers = Executors.newFixedThreadPool(2);
    try {
      var holder =
          workers.submit(
              () -> {
                Runnable write =
                    () ->
                        fixture.runInTransaction(
                            () -> {
                              long session = fixture.currentSessionId(SESSION_ID);
                              properties.putProperty(id, PROPERTY, "holder");
                              holderSession.complete(session);
                              awaitRelease(releaseHolder);
                              if (rollbackHolder) {
                                throw new RollbackHolder();
                              }
                            });
                try {
                  if (rollbackHolder) {
                    assertThrows(RollbackHolder.class, write::run);
                  } else {
                    write.run();
                  }
                } catch (RuntimeException | Error failure) {
                  holderSession.completeExceptionally(failure);
                  throw failure;
                }
              });

      long holderId = holderSession.get(15, TimeUnit.SECONDS);
      var waiter =
          workers.submit(
              () -> {
                try {
                  fixture.runInTransaction(
                      () -> {
                        waiterSession.complete(fixture.currentSessionId(SESSION_ID));
                        properties.putProperty(id, PROPERTY, "replacement");
                        properties.putProperty(id, FOLLOW_UP, "committed");
                      });
                } catch (RuntimeException | Error failure) {
                  waiterSession.completeExceptionally(failure);
                  throw failure;
                }
              });

      long waiterId = waiterSession.get(15, TimeUnit.SECONDS);
      assertTrue(waiterId != holderId && awaitBlocked(waiterId, holderId));
      releaseHolder.countDown();
      holder.get(15, TimeUnit.SECONDS);
      waiter.get(15, TimeUnit.SECONDS);

      assertEquals(
          Map.of(PROPERTY, "replacement", FOLLOW_UP, "committed"),
          properties.getPropertiesByPrefix(id, "write."));
      properties.putProperty(id, PROPERTY, "serial-replacement");
      assertEquals("serial-replacement", properties.getProperty(id, PROPERTY).orElseThrow());
    } finally {
      releaseHolder.countDown();
      workers.shutdownNow();
      assertTrue(workers.awaitTermination(30, TimeUnit.SECONDS));
    }
  }

  @Test
  void newKeyUsesOneWriteAndReplacementUsesTheExistingRow() {
    UUID id = createJob();
    var properties = properties();
    var executions = new ArrayList<String>();
    fixture.observeNativeQueries(
        (sql, event) -> {
          if (event.completed() && event.operation().equals("executeUpdate")) {
            String statement = sql.stripLeading().split("\\s+", 2)[0];
            executions.add(statement + ":" + event.result());
          }
        });
    try {
      properties.putProperty(id, PROPERTY, "first");
      assertEquals(List.of("INSERT:1"), executions);
      executions.clear();
      properties.putProperty(id, PROPERTY, "replacement");
      assertEquals(List.of("INSERT:0", "UPDATE:1"), executions);
      assertEquals("replacement", properties.getProperty(id, PROPERTY).orElseThrow());
    } finally {
      fixture.observeNativeQueries((sql, event) -> {});
    }
  }

  @Test
  void nullWritesStayAbsentAndEmptyWritesAllowSubsequentReplacement() {
    UUID id = createJob();
    var properties = properties();

    properties.putProperty(id, PROPERTY, null);
    assertTrue(properties.getProperty(id, PROPERTY).isEmpty());
    assertEquals(Map.of(), properties.getPropertiesByPrefix(id, "write."));
    properties.putProperty(id, PROPERTY, "");
    properties.putProperty(id, PROPERTY, "café");
    assertEquals("café", properties.getProperty(id, PROPERTY).orElseThrow());
    properties.putProperty(id, PROPERTY, null);
    assertTrue(properties.getProperty(id, PROPERTY).isEmpty());
    assertEquals(Map.of(), properties.getPropertiesByPrefix(id, "write."));
  }

  @Test
  void missingJobStillRaisesTheForeignKeyViolation() {
    RuntimeException failure =
        assertThrows(
            RuntimeException.class,
            () -> properties().putProperty(new UUID(0, 601), PROPERTY, "value"));
    for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
      if (cause instanceof SQLException sql) {
        assertEquals(2291, sql.getErrorCode());
        assertTrue(sql.getMessage().contains("FK_JOB_PROPERTIES_JOB"));
        return;
      }
    }
    fail("Expected the property foreign key violation", failure);
  }

  private boolean awaitBlocked(long waiter, long holder) {
    var container = fixture.container();
    return JdbcLockWait.awaitBlockedSession(
        () ->
            DriverManager.getConnection(container.getJdbcUrl(), "system", container.getPassword()),
        "SELECT COUNT(*) FROM v$session WHERE sid = ? AND blocking_session = ?",
        LOCK_WAIT,
        waiter,
        holder);
  }

  private static void awaitRelease(CountDownLatch latch) {
    try {
      assertTrue(latch.await(30, TimeUnit.SECONDS), "Holder release timed out");
    } catch (InterruptedException failure) {
      Thread.currentThread().interrupt();
      fail("Holder interrupted", failure);
    }
  }

  private UUID createJob() {
    return fixture.store().create(fixture.newPendingJob()).getId();
  }

  private JobPropertyStore properties() {
    return fixture.store().capability(JobPropertyStore.class).orElseThrow();
  }

  private static final class RollbackHolder extends RuntimeException {}
}
