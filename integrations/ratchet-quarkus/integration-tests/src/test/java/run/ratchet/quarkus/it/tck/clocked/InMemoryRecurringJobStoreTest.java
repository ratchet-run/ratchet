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
package run.ratchet.quarkus.it.tck.clocked;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.ExecutorTargets;
import run.ratchet.api.RecurringMisfirePolicy;
import run.ratchet.api.RecurringOverlapPolicy;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.store.spi.RecurringJobStore;

class InMemoryRecurringJobStoreTest {
  private static final Instant NEXT_FIRE = Instant.parse("2026-12-12T12:00:00Z");

  @Test
  void preservingUpdateRetainsAReplacementMadeAfterTheRead() {
    var store = new InMemoryJobStore(Clock.systemUTC());
    var id = UUID.randomUUID();
    String originalCron = "0 0 * * * ?";
    String updatedCron = "0 15 * * * ?";
    store.createRecurring(definition(id, originalCron, ExecutorTargets.VIRTUAL), List.of());

    var readBeforeReplacement = store.findRecurringByBusinessKey("billing").orElseThrow();
    var updatedFields = definition(id, updatedCron, readBeforeReplacement.executionTarget());
    assertTrue(
        store.updateRecurring(
            id, definition(id, originalCron, ExecutorTargets.PLATFORM), List.of()));

    assertTrue(store.updateRecurringPreservingExecutionTarget(id, updatedFields, List.of()));
    var persisted = store.findRecurringByBusinessKey("billing").orElseThrow();
    assertEquals(id, persisted.id());
    assertEquals(updatedCron, persisted.cronExpr());
    assertEquals(ExecutorTargets.PLATFORM, persisted.executionTarget());

    assertTrue(store.updateRecurring(id, definition(id, originalCron, null), List.of()));
    assertTrue(store.updateRecurringPreservingExecutionTarget(id, updatedFields, List.of()));
    assertNull(store.getRecurring(id).orElseThrow().executionTarget());
  }

  @Test
  void updatesKeepTheFireTimeUnlessTheScheduleChanges() {
    var store = new InMemoryJobStore(Clock.systemUTC());
    var id = UUID.randomUUID();
    var read = definition(id, "0 0 * * * ?", ExecutorTargets.VIRTUAL);
    Instant advanced = read.nextFire().plusSeconds(3600);
    store.createRecurring(definition(id, read.cronExpr(), null, advanced), List.of());

    assertTrue(store.updateRecurring(id, read, List.of()));
    assertEquals(advanced, store.getRecurring(id).orElseThrow().nextFire());
    assertTrue(store.updateRecurringPreservingExecutionTarget(id, read, List.of()));
    assertEquals(advanced, store.getRecurring(id).orElseThrow().nextFire());

    assertTrue(store.updateRecurring(id, definition(id, "0 15 * * * ?", null), List.of()));
    assertEquals(read.nextFire(), store.getRecurring(id).orElseThrow().nextFire());
  }

  @Test
  void preservingUpdateDoesNotCreateAMissingDefinition() {
    var store = new InMemoryJobStore(Clock.systemUTC());
    var id = UUID.randomUUID();
    assertFalse(
        store.updateRecurringPreservingExecutionTarget(
            id, definition(id, "0 0 * * * ?", null), List.of()));
    assertTrue(store.getRecurring(id).isEmpty());
  }

  @Test
  void annotationDefinitionsCountOnlyForNodesThatNameThem() {
    var store = new InMemoryJobStore(Clock.systemUTC());
    var id = UUID.randomUUID();
    store.createRecurring(
        definition(id, "0 0 * * * ?", null), List.of(RecurringJobStore.ANNOTATION_TAG));

    assertEquals(Set.of("billing"), store.findRecurringAnnotationKeys());
    assertEquals(Optional.empty(), store.findEarliestRecurringNextFire(Set.of("other")));
    assertEquals(Optional.of(NEXT_FIRE), store.findEarliestRecurringNextFire(Set.of("billing")));

    store.replaceRecurringTags(store.getRecurring(id).orElseThrow(), List.of());
    assertEquals(Set.of(), store.findRecurringAnnotationKeys());
    assertEquals(Optional.of(NEXT_FIRE), store.findEarliestRecurringNextFire(Set.of()));
  }

  private static RecurringJobDefinition definition(UUID id, String cron, String executionTarget) {
    return definition(id, cron, executionTarget, NEXT_FIRE);
  }

  private static RecurringJobDefinition definition(
      UUID id, String cron, String executionTarget, Instant nextFire) {
    return new RecurringJobDefinition(
        id,
        cron,
        "UTC",
        nextFire,
        false,
        null,
        2,
        0,
        BackoffPolicy.NONE,
        0,
        0,
        null,
        null,
        null,
        "billing",
        null,
        executionTarget,
        Instant.parse("2026-12-12T11:00:00Z"),
        null,
        false,
        RecurringMisfirePolicy.defaults(),
        RecurringOverlapPolicy.ALLOW);
  }
}
