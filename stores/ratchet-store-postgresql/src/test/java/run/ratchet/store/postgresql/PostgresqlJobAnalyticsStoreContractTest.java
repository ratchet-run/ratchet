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
package run.ratchet.store.postgresql;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.spi.JobStore;
import run.ratchet.tck.store.AbstractSqlJobAnalyticsStoreContract;

class PostgresqlJobAnalyticsStoreContractTest extends AbstractSqlJobAnalyticsStoreContract {

  private final PostgresqlTestFixture fixture = new PostgresqlTestFixture();

  @ParameterizedTest
  @ValueSource(strings = {"2026-01-15T12:00:00.123456Z", "1969-12-31T23:59:59.999999Z"})
  void readyCountDoesNotRoundCutoffsUp(String firstTime) {
    Instant first = Instant.parse(firstTime);
    Instant second = first.plus(1, ChronoUnit.MICROS);
    var earlier = newPendingJob();
    earlier.setScheduledTime(first);
    var later = newPendingJob();
    later.setScheduledTime(second);
    store().create(earlier);
    store().create(later);
    assertEquals(first, store().findById(earlier.getId()).orElseThrow().getScheduledTime());
    assertEquals(second, store().findById(later.getId()).orElseThrow().getScheduledTime());

    var analytics = analyticsStore();
    assertAll(
        () -> assertEquals(0L, analytics.countReadyJobs(first.minus(1, ChronoUnit.MICROS))),
        () ->
            assertEquals(0L, analytics.countReadyJobs(first.minusNanos(1)), "before the first row"),
        () -> assertEquals(1L, analytics.countReadyJobs(first)),
        () -> assertEquals(1L, analytics.countReadyJobs(first.plusNanos(499)), "below halfway"),
        () -> assertEquals(1L, analytics.countReadyJobs(first.plusNanos(500)), "halfway"),
        () ->
            assertEquals(
                1L, analytics.countReadyJobs(second.minusNanos(1)), "before the second row"),
        () -> assertEquals(2L, analytics.countReadyJobs(second)));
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
