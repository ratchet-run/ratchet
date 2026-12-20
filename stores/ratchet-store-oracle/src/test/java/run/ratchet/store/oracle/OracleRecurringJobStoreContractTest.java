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
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobFilter;
import run.ratchet.api.RecurringOverlapPolicy;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.id.UuidV7Factory;
import run.ratchet.store.spi.JobPropertyStore;
import run.ratchet.store.spi.RecurringExecutionPlan;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.store.spi.TagStore;
import run.ratchet.tck.store.AbstractRecurringJobStoreContract;
import run.ratchet.tck.store.JobStoreContractFixture;

class OracleRecurringJobStoreContractTest extends AbstractRecurringJobStoreContract {

  private final OracleTestFixture fixture = new OracleTestFixture();

  @Test
  void recurringPropertyFiltersSeparateEmptyNullAndNonemptyValues() {
    UUID empty = recurringWithProperty("");
    UUID nonempty = recurringWithProperty("café");
    recurringWithProperty(null);
    assertRecurringMatches(
        JobFilter.builder().propertyEquals("fixture.value", "").build(), Set.of(empty));
    assertRecurringMatches(
        JobFilter.builder().propertyIn("fixture.value", Set.of("", "café")).build(),
        Set.of(empty, nonempty));
    assertRecurringMatches(
        JobFilter.builder().propertyEquals("fixture.value", "café").build(), Set.of(nonempty));
  }

  private UUID recurringWithProperty(String value) {
    UUID id = UuidV7Factory.create();
    recurringStore()
        .createRecurring(
            definition(id, "0 * * * * ?", Instant.parse("2027-01-01T00:00:00Z")), List.of());
    // Extension properties reference scheduler_job. Seed its valid owner with the ID used
    // by the existing recurring SQL predicate so this fixture exercises that predicate.
    var executable = fixture.newPendingJob();
    executable.setId(id);
    fixture.store().create(executable);
    fixture
        .store()
        .capability(JobPropertyStore.class)
        .orElseThrow()
        .putProperty(id, "fixture.value", value);
    return id;
  }

  private void assertRecurringMatches(JobFilter filter, Set<UUID> expected) {
    assertEquals(
        expected,
        recurringStore().searchRecurring(filter, 10, 0).stream()
            .map(RecurringJobDefinition::id)
            .collect(Collectors.toSet()));
    assertEquals(expected.size(), recurringStore().countRecurring(filter));
  }

  @Override
  protected RecurringJobStore recurringStore() {
    return (RecurringJobStore) fixture.store();
  }

  @Override
  protected JobStoreContractFixture jobFixture() {
    return fixture;
  }

  @Override
  protected TagStore tagStore() {
    return (TagStore) fixture.store();
  }

  @Override
  protected JobPayload noopPayload() {
    return new JobPayload("run.ratchet.tck.store.NoopTask", "run", "()V", true, List.of(), null);
  }

  @Override
  protected void cleanupRecurringStore() {
    fixture.cleanupStore();
  }

  @Override
  protected void commitRecurringPlansWithLaterFailure(List<RecurringExecutionPlan> plans) {
    var second = plans.get(1);
    // SQL inserts children before advancing masters. Make those inserts valid, then fail
    // at the second master's archive statement after the first master's UPDATE completed.
    var validPlans =
        List.of(
            plans.get(0), new RecurringExecutionPlan(second.claim(), List.of(), second.nextFire()));
    fixture.failBeforeRecurringArchiveAfterAdvance(
        () -> recurringStore().commitRecurringExecutions(validPlans));
  }

  @Test
  void supportsSkippingOverlappingRuns() {
    assertTrue(recurringStore().supportsOverlapPolicy(RecurringOverlapPolicy.SKIP));
  }
}
