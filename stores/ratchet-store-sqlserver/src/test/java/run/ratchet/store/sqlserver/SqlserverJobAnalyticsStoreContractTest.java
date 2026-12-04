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

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.spi.JobStore;
import run.ratchet.tck.store.AbstractSqlJobAnalyticsStoreContract;

class SqlserverJobAnalyticsStoreContractTest extends AbstractSqlJobAnalyticsStoreContract {

  private final SqlserverTestFixture fixture = new SqlserverTestFixture();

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

  @Test
  void taggedParamCountsPreserveCaseAccentsAndTrailingSpace() {
    String key = "identity\tkey";
    String tag = "tagged-param-identity";
    for (String value : List.of("café", "CAFE", "cafe", "café ", "café")) {
      var job = newPendingJob();
      job.setParams(Map.of(key, value, "identity key", "unrelated"));
      job = persist(job);
      store().insertTags(job.getId(), List.of(tag));
    }

    assertEquals(
        Map.of("café", 2L, "CAFE", 1L, "cafe", 1L, "café ", 1L),
        analyticsStore().countJobsByParamForTag(tag, key));
  }
}
