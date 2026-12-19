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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobFilter;
import run.ratchet.api.JobStatus;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.spi.JobQueryStore;
import run.ratchet.store.spi.JobStore;
import run.ratchet.tck.store.AbstractJobPropertyStoreContract;

class OracleJobPropertyStoreContractTest extends AbstractJobPropertyStoreContract {

  private final OracleTestFixture fixture = new OracleTestFixture();

  @Test
  void emptyValueSurvivesInsertReplacementAndNullTransitions() {
    var id = persist(newPendingJob()).getId();
    var properties = propertyStore();
    properties.putProperty(id, "fixture.empty", "");
    properties.putProperty(id, "fixture.replaced", "before");
    properties.putProperty(id, "fixture.replaced", "");
    properties.putProperty(id, "fixture.null", null);

    assertEquals(Optional.of(""), properties.getProperty(id, "fixture.empty"));
    assertEquals(Optional.of(""), properties.getProperty(id, "fixture.replaced"));
    assertEquals(Optional.empty(), properties.getProperty(id, "fixture.null"));
    assertEquals(
        Map.of("fixture.empty", "", "fixture.replaced", ""),
        properties.getPropertiesByPrefix(id, "fixture."));

    properties.putProperty(id, "fixture.empty", null);
    properties.putProperty(id, "fixture.replaced", "café");
    properties.putProperty(id, "fixture.null", "");
    assertEquals(Optional.empty(), properties.getProperty(id, "fixture.empty"));
    assertEquals(Optional.of("café"), properties.getProperty(id, "fixture.replaced"));
    assertEquals(Optional.of(""), properties.getProperty(id, "fixture.null"));
    assertEquals(
        Map.of("fixture.replaced", "café", "fixture.null", ""),
        properties.getPropertiesByPrefix(id, "fixture."));
  }

  @Test
  void livePropertyFiltersSeparateEmptyNullAndNonemptyValues() {
    String key = "fixture.filter";
    var empty = persist(newPendingJob()).getId();
    var nonempty = persist(newPendingJob()).getId();
    var whitespace = persist(newPendingJob()).getId();
    var nullValue = persist(newPendingJob()).getId();
    persist(newPendingJob());
    propertyStore().putProperty(empty, key, "");
    propertyStore().putProperty(nonempty, key, "café");
    propertyStore().putProperty(whitespace, key, " ");
    propertyStore().putProperty(nullValue, key, null);

    assertMatches(JobFilter.builder().propertyEquals(key, "").build(), Set.of(empty));
    assertMatches(
        JobFilter.builder().propertyIn(key, Set.of("", "café")).build(), Set.of(empty, nonempty));
    assertMatches(JobFilter.builder().propertyEquals(key, "café").build(), Set.of(nonempty));
    assertMatches(JobFilter.builder().propertyEquals(key, " ").build(), Set.of(whitespace));
  }

  @Test
  void archivesRoundTripEmptyPropertyWithoutRestoringNullAsEmpty() {
    JobEntity single = completedWithProperties();
    archiveStore().archiveAndDeleteJobsBatch(List.of(single.getId()), "test", "test-node");
    var archived = archiveStore().findArchivedJob(single.getId()).orElseThrow();
    assertEquals("{\"fixture.empty\":\"\"}", archived.getProperties());
    assertEquals(
        archived.getProperties(),
        archiveStore().findArchivedJob(single.getId()).orElseThrow().getProperties());

    JobEntity batch = completedWithProperties();
    assertEquals(
        1, archiveStore().archiveAndDeleteJobsBatch(List.of(batch.getId()), "test", "test-node"));
    assertTrue(store().findById(batch.getId()).isEmpty());
    assertEquals(
        archived.getProperties(),
        archiveStore().findArchivedJob(batch.getId()).orElseThrow().getProperties());
  }

  private JobEntity completedWithProperties() {
    var id = persist(newPendingJob()).getId();
    propertyStore().putProperty(id, "fixture.empty", "");
    propertyStore().putProperty(id, "fixture.null", null);
    assertTrue(store().compareAndSwapStatus(id, JobStatus.PENDING, JobStatus.RUNNING, null));
    store()
        .markJobSucceeded(id, null, null, Instant.EPOCH, Instant.EPOCH.plusSeconds(1), 100L, 50L);
    return store().findById(id).orElseThrow();
  }

  private void assertMatches(JobFilter filter, Set<UUID> expected) {
    var query = store().capability(JobQueryStore.class).orElseThrow();
    assertEquals(
        expected,
        query.searchJobs(filter, 10, 0).stream().map(JobEntity::getId).collect(Collectors.toSet()));
    assertEquals(expected.size(), query.countJobs(filter));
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
