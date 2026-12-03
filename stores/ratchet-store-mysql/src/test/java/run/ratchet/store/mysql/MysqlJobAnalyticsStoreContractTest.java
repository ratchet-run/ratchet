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

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Instant;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobStatus;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.spi.JobStore;
import run.ratchet.tck.store.AbstractSqlJobAnalyticsStoreContract;

class MysqlJobAnalyticsStoreContractTest extends AbstractSqlJobAnalyticsStoreContract {

  private final MysqlTestFixture fixture = new MysqlTestFixture();

  @Test
  void retryRateDoesNotDependOnSessionDivisionPrecision() {
    Instant since = Instant.now().minusSeconds(60);
    var retried = newPendingJob();
    retried.setAttempts(1);
    retried = persist(retried);
    persist(newPendingJob());
    var completed = persist(newPendingJob());
    store().compareAndSwapStatus(completed.getId(), JobStatus.PENDING, JobStatus.RUNNING, null);
    Instant now = Instant.now();
    store().markJobSucceeded(completed.getId(), null, null, now, now, 0L, 0L);

    assertEquals(1, store().findById(retried.getId()).orElseThrow().getAttempts());
    assertEquals(1L, analyticsStore().countJobsWithRetries());
    assertEquals(2L, store().countPendingJobs());
    assertEquals(1L, analyticsStore().countJobsByStatus(JobStatus.SUCCEEDED));

    fixture.runInTransaction(
        () -> {
          String precisionQuery = "SELECT @@SESSION.div_precision_increment";
          long originalPrecision = fixture.currentSessionId(precisionQuery);
          double originalRate = analyticsStore().getRetryRateStats(since);
          double zeroPrecisionRate;
          try {
            fixture.executeInCurrentTransaction("SET SESSION div_precision_increment = 0");
            assertEquals(0L, fixture.currentSessionId(precisionQuery));
            zeroPrecisionRate = analyticsStore().getRetryRateStats(since);
          } finally {
            fixture.executeInCurrentTransaction(
                "SET SESSION div_precision_increment = " + originalPrecision);
          }
          assertEquals(originalPrecision, fixture.currentSessionId(precisionQuery));
          assertAll(
              () -> assertEquals(1.0 / 3.0, originalRate, 1e-12, "original session precision"),
              () -> assertEquals(1.0 / 3.0, zeroPrecisionRate, 1e-12, "zero session precision"),
              () -> assertEquals(0.0, analyticsStore().getRetryRateStats(now.plusSeconds(60))));
        });
  }

  @Test
  void readyCountUsesInclusiveMicrosecondCutoffs() {
    assertInclusiveReadyCutoffs();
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
