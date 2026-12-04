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

import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobFilter;
import run.ratchet.api.JobStatus;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.util.ExtensionArchiveJson;
import run.ratchet.tck.store.AbstractJobPropertyStoreContract;

class SqlserverJobPropertyStoreContractTest extends AbstractJobPropertyStoreContract {

  private final SqlserverTestFixture fixture = new SqlserverTestFixture();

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
  void unicodePropertiesSurviveReplacementIndexedFilteringAndArchival() {
    var one = persist(newPendingJob());
    var two = persist(newPendingJob());
    String prefix = "漢".repeat(511) + "😀";
    String exact = prefix + "界".repeat(511);
    String other = prefix + "異".repeat(511);
    String key = "ext.value";
    propertyStore().putProperty(one.getId(), key, "old");
    propertyStore().putProperty(one.getId(), key, exact);
    propertyStore().putProperty(two.getId(), key, other);
    assertEquals(exact, propertyStore().getProperty(one.getId(), key).orElseThrow());
    assertEquals(Map.of(key, exact), propertyStore().getPropertiesByPrefix(one.getId(), "ext."));
    assertEquals(
        1,
        queryStore()
            .countJobs(JobFilter.builder().propertyIn(key, List.of(exact, "absent")).build()));
    assertEquals(
        0, queryStore().countJobs(JobFilter.builder().propertyEquals(key, exact + "x").build()));

    store().compareAndSwapStatus(one.getId(), JobStatus.PENDING, JobStatus.RUNNING, null);
    store()
        .markJobSucceeded(
            one.getId(), null, null, Instant.EPOCH, Instant.EPOCH.plusSeconds(1), 100L, 50L);
    archiveStore().archiveJob(store().findById(one.getId()).orElseThrow(), "tck", "node");
    assertEquals(
        ExtensionArchiveJson.propertiesJson(Map.of(key, exact)),
        archiveStore().findArchivedJob(one.getId()).orElseThrow().getProperties());
  }

  @Test
  void propertyComparisonPreservesBinaryCollationAndSpacePadding() {
    var job = persist(newPendingJob());
    propertyStore().putProperty(job.getId(), "ext.key", "É ");
    for (String match : List.of("É", "É ", "É  ")) {
      assertEquals(
          1, queryStore().countJobs(JobFilter.builder().propertyEquals("ext.key", match).build()));
    }
    for (String mismatch : List.of("é", "E")) {
      assertEquals(
          0,
          queryStore().countJobs(JobFilter.builder().propertyEquals("ext.key", mismatch).build()));
    }
  }
}
