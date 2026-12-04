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
package run.ratchet.tck.store.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import jakarta.persistence.PersistenceException;
import java.sql.SQLTransientConnectionException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.tck.store.JpaContainerFixture;

/** Exercises a fault at the real count read of a two-statement retry increment. */
public abstract class AbstractSqlAttemptIncrementMetricsTest {
  private final MetricsCollector metrics = mock(MetricsCollector.class);

  protected final MetricsCollector metrics() {
    return metrics;
  }

  protected abstract JpaContainerFixture fixture();

  protected abstract String readbackSql();

  @AfterEach
  void cleanUp() {
    fixture().cleanupStore();
  }

  @Test
  void transientReadbackFailureRollsBackAndRecordsOneFailure() {
    var fixture = fixture();
    var store = fixture.store();
    var id = store.create(fixture.newPendingJob()).getId();
    assertTrue(store.tryPickUpJob(id, "attempt-increment-metrics"));
    var before = store.findById(id).orElseThrow();

    fixture.observeNativeQueries(
        (sql, event) -> {
          if (event.completed()
              && event.operation().equals("getSingleResult")
              && readbackSql().equals(sql.strip())) {
            assertEquals(before.getAttempts() + 1, ((Number) event.result()).intValue());
            throw new PersistenceException(
                new SQLTransientConnectionException("Injected attempt readback failure", "08006"));
          }
        });
    try {
      assertThrows(
          RatchetTransientStoreException.class,
          () ->
              fixture.runInTransaction(
                  () ->
                      store.incrementRetryAttempt(id, before.getClaimSeq(), before.getAttempts())));
    } finally {
      fixture.observeNativeQueries((sql, event) -> {});
    }

    var after = store.findById(id).orElseThrow();
    assertEquals(before.getAttempts(), after.getAttempts());
    assertEquals(before.getVersion(), after.getVersion());
    assertEquals(before.getClaimSeq(), after.getClaimSeq());
    var outcome = ArgumentCaptor.forClass(String.class);
    verify(metrics)
        .storeOperation(anyString(), eq("increment_retry_attempt"), outcome.capture(), anyLong());
    assertEquals("transient_failure", outcome.getValue());
  }
}
