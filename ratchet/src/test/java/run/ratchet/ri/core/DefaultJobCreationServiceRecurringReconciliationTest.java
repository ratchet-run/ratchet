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
package run.ratchet.ri.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Predicate;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.ExecutorTargets;
import run.ratchet.api.JobFilter;
import run.ratchet.api.JobHandle;
import run.ratchet.api.JobOptions;
import run.ratchet.api.JobPriority;
import run.ratchet.api.NodeTagFilter;
import run.ratchet.api.RecurringJobBuilder;
import run.ratchet.api.RecurringMisfirePolicy;
import run.ratchet.api.RecurringOverlapPolicy;
import run.ratchet.api.ResourceLimit;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.api.exception.ResourceNotConfiguredException;
import run.ratchet.ri.core.internal.JakartaAfterCommitRegistrar;
import run.ratchet.ri.core.internal.JobWakeupService;
import run.ratchet.ri.payload.DefaultJobInvocationResolver;
import run.ratchet.ri.security.DefaultErrorSanitizer;
import run.ratchet.ri.security.JobPayloadInputValidator;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.spi.ArchivedRecurringJob;
import run.ratchet.store.spi.BatchStore;
import run.ratchet.store.spi.JobBulkStore;
import run.ratchet.store.spi.JobCrudStore;
import run.ratchet.store.spi.RecurringClaimScan;
import run.ratchet.store.spi.RecurringExecutionPlan;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.store.spi.RecurringScanPosition;
import run.ratchet.store.spi.ResourcePermitStore;
import run.ratchet.store.spi.StoredRecurringJob;
import run.ratchet.store.spi.TagStore;
import run.ratchet.store.spi.WorkflowConditionStore;

class DefaultJobCreationServiceRecurringReconciliationTest {

  private static final Instant START = Instant.parse("2026-05-27T12:00:00Z");
  private static final String BUSINESS_KEY = "invoice-rollup";

  public static void noopTask() {}

  @Test
  void submitRecurring_reusesExistingMaster_whenBusinessKeyIsRegisteredAgain() {
    FakeRecurringJobStore store = new FakeRecurringJobStore();
    MutableClock clock = new MutableClock(START);
    DefaultJobCreationService service = newService(store, clock);

    UUID firstId =
        submit(service, "0 * * * * ?", ZoneOffset.UTC, JobOptions.defaults(), BUSINESS_KEY).id();
    clock.advance(Duration.ofMinutes(30));

    UUID secondId =
        submit(service, "0 * * * * ?", ZoneOffset.UTC, JobOptions.defaults(), BUSINESS_KEY).id();

    assertEquals(firstId, secondId);
    assertEquals(1, store.size());
    assertEquals(1, store.createCount());
  }

  @Test
  void submitRecurring_preservesNextFire_whenBusinessKeyIsRegisteredAgainUnchanged() {
    FakeRecurringJobStore store = new FakeRecurringJobStore();
    MutableClock clock = new MutableClock(START);
    DefaultJobCreationService service = newService(store, clock);

    submit(service, "0 * * * * ?", ZoneOffset.UTC, JobOptions.defaults(), BUSINESS_KEY);
    Instant originalNextFire = store.onlyDefinition().nextFire();
    clock.advance(Duration.ofMinutes(30));

    submit(service, "0 * * * * ?", ZoneOffset.UTC, JobOptions.defaults(), BUSINESS_KEY);

    assertEquals(originalNextFire, store.onlyDefinition().nextFire());
    assertEquals(0, store.updateCount());
  }

  @Test
  void submitRecurring_updatesExistingMaster_whenCronZoneOrOptionsChange() {
    FakeRecurringJobStore store = new FakeRecurringJobStore();
    MutableClock clock = new MutableClock(START);
    DefaultJobCreationService service = newService(store, clock);
    JobOptions updatedOptions =
        JobOptions.defaults()
            .withPriority(JobPriority.HIGH)
            .withMaxRetries(3)
            .withBackoff(BackoffPolicy.FIXED, Duration.ofSeconds(5))
            .withTimeout(Duration.ofSeconds(30));

    UUID firstId =
        submit(service, "0 * * * * ?", ZoneOffset.UTC, JobOptions.defaults(), BUSINESS_KEY).id();
    UUID secondId =
        submit(service, "0 30 9 * * ?", ZoneId.of("America/New_York"), updatedOptions, BUSINESS_KEY)
            .id();

    RecurringJobDefinition updated = store.onlyDefinition();
    assertEquals(firstId, secondId);
    assertEquals(1, store.size());
    assertEquals(1, store.updateCount());
    assertEquals("0 30 9 * * ?", updated.cronExpr());
    assertEquals("America/New_York", updated.zoneId());
    assertEquals(Instant.parse("2026-05-27T13:30:00Z"), updated.nextFire());
    assertEquals(JobPriority.HIGH.persistedCode(), updated.priority());
    assertEquals(3, updated.maxRetries());
    assertEquals(BackoffPolicy.FIXED, updated.backoffPolicy());
    assertEquals(5_000, updated.backoffParamMs());
    assertEquals(30, updated.timeoutSec());
  }

  @Test
  void reRegistrationPreservesOnlyAnUnchangedTargetAndKeepsCustomStoreUpdates() {
    var store = new FakeRecurringJobStore();
    var service = newService(store, new MutableClock(START));
    UUID id = registration(service, JobOptions.defaults()).virtual().submit().id();
    String storedTarget = "\u2003virtual  ";
    store.seedStoredExecutionTarget(storedTarget);
    var changed = JobOptions.defaults().withPriority(JobPriority.HIGH);

    assertEquals(id, registration(service, JobOptions.defaults()).virtual().submit().id());
    assertEquals(0, store.updateCount());
    assertEquals(storedTarget, store.onlyDefinition().executionTarget());

    assertEquals(id, registration(service, changed).virtual().submit().id());
    assertEquals(1, store.preservedTargetUpdates);
    assertEquals(1, store.updateCount());
    assertEquals(JobPriority.HIGH.persistedCode(), store.onlyDefinition().priority());
    assertEquals(storedTarget, store.onlyDefinition().executionTarget());

    assertEquals(id, registration(service, changed).platform().submit().id());
    assertEquals(ExecutorTargets.PLATFORM, store.onlyDefinition().executionTarget());
    assertEquals(id, registration(service, changed).submit().id());
    assertNull(store.onlyDefinition().executionTarget());
    assertEquals(1, store.preservedTargetUpdates);
    assertEquals(3, store.updateCount());
  }

  @Test
  void changedTagsReplaceStoredTagsAndCanBeCleared() {
    var store = new FakeRecurringJobStore();
    var service = newService(store, new MutableClock(START));
    var options = JobOptions.defaults();
    UUID id = registration(service, options).withTags(List.of("old")).submit().id();
    assertEquals(Set.of("old"), store.tagsById.get(id));

    registration(service, options).withTags(List.of("billing")).submit();
    assertEquals(Set.of("billing"), store.tagsById.get(id));
    registration(service, options).submit();
    assertEquals(Set.of(), store.tagsById.get(id));
  }

  @Test
  void annotationTakesOverProgrammaticSchedule() {
    var store = new FakeRecurringJobStore();
    var service = newService(store, new MutableClock(START));
    var options = JobOptions.defaults();
    UUID id = registration(service, options, false).submit().id();
    registration(service, options, true)
        .withTags(List.of(RecurringJobStore.ANNOTATION_TAG))
        .submit();
    assertEquals(Set.of(RecurringJobStore.ANNOTATION_TAG), store.tagsById.get(id));
  }

  @Test
  void programmaticRegistrationRemovesAnnotationTag() {
    var store = new FakeRecurringJobStore();
    var service = newService(store, new MutableClock(START));
    var options = JobOptions.defaults();
    UUID id =
        registration(service, options, true)
            .withTags(List.of(RecurringJobStore.ANNOTATION_TAG))
            .submit()
            .id();
    registration(service, options, false).withTags(List.of("billing")).submit();
    assertEquals(Set.of("billing"), store.tagsById.get(id));
  }

  @Test
  void tagsOnlyChangePreservesFireAdvancedAfterLookup() {
    var store = new FakeRecurringJobStore();
    var service = newService(store, new MutableClock(START));
    UUID id = registration(service, JobOptions.defaults()).submit().id();
    Instant advanced = store.onlyDefinition().nextFire().plusSeconds(60);
    store.advanceAfterLookup = advanced;

    registration(service, JobOptions.defaults()).withTags(List.of("billing")).submit();

    assertEquals(1, store.tagReplacements);
    assertEquals(0, store.updateCount());
    assertEquals(Set.of("billing"), store.tagsById.get(id));
    assertEquals(advanced, store.onlyDefinition().nextFire());
  }

  @Test
  void changedSettingsKeepTheFireTimeAdvancedAfterLookup() {
    var store = new FakeRecurringJobStore();
    var service = newService(store, new MutableClock(START), permitStoreWithLimits("export"));
    registration(service, JobOptions.defaults()).submit();
    var withResource = registration(service, JobOptions.defaults()).withResource("export");
    var withTarget = registration(service, JobOptions.defaults()).withResource("export").virtual();

    for (var changed : List.of(withResource, withTarget)) {
      Instant advanced = store.onlyDefinition().nextFire().plusSeconds(60);
      store.advanceAfterLookup = advanced;
      changed.submit();
      assertEquals(advanced, store.onlyDefinition().nextFire());
    }
    assertEquals(2, store.updateCount());
    assertEquals(1, store.preservedTargetUpdates);
  }

  @Test
  void tagRetryPreservesTargetSetByAnotherRegistration() {
    var store = new FakeRecurringJobStore();
    var service = newService(store, new MutableClock(START));
    var options = JobOptions.defaults();
    UUID id = registration(service, options).submit().id();
    store.beforeTagReplacement = () -> registration(service, options).virtual().submit();

    registration(service, options).withTags(List.of("billing")).submit();

    assertEquals(ExecutorTargets.VIRTUAL, store.onlyDefinition().executionTarget());
    assertEquals(Set.of("billing"), store.tagsById.get(id));
  }

  @Test
  void requestedTargetChangeReplacesStoredTargetAndTags() {
    var store = new FakeRecurringJobStore();
    var service = newService(store, new MutableClock(START));
    var options = JobOptions.defaults();
    UUID id = registration(service, options).virtual().submit().id();

    registration(service, options).platform().withTags(List.of("billing")).submit();

    assertEquals(ExecutorTargets.PLATFORM, store.onlyDefinition().executionTarget());
    assertEquals(Set.of("billing"), store.tagsById.get(id));
  }

  @Test
  void definitionReplacedByAnotherNodeAfterLookupIsWrittenWithTheTags() {
    var store = new FakeRecurringJobStore();
    var service = newService(store, new MutableClock(START));
    var options = JobOptions.defaults();
    UUID id = registration(service, options).submit().id();
    store.beforeTagReplacement =
        () ->
            registration(service, options.withPriority(JobPriority.HIGH))
                .withTags(List.of("reports"))
                .submit();

    registration(service, options).withTags(List.of("billing")).submit();

    assertEquals(options.priority().persistedCode(), store.onlyDefinition().priority());
    assertEquals(Set.of("billing"), store.tagsById.get(id));
  }

  @Test
  void changedDefinitionReplacesTagsWithAndWithoutTargetChange() {
    var store = new FakeRecurringJobStore();
    var service = newService(store, new MutableClock(START));
    UUID id = registration(service, JobOptions.defaults()).virtual().submit().id();
    var changed = JobOptions.defaults().withPriority(JobPriority.HIGH);
    registration(service, changed).virtual().withTags(List.of("billing")).submit();
    assertEquals(1, store.preservedTargetUpdates);
    assertEquals(Set.of("billing"), store.tagsById.get(id));

    registration(service, changed).platform().withTags(List.of("reports")).submit();
    assertEquals(2, store.updateCount());
    assertEquals(1, store.preservedTargetUpdates);
    assertEquals(0, store.tagReplacements);
    assertEquals(Set.of("reports"), store.tagsById.get(id));
  }

  private static DefaultRecurringJobBuilder registration(
      DefaultJobCreationService service, JobOptions options) {
    return registration(service, options, false);
  }

  private static DefaultRecurringJobBuilder registration(
      DefaultJobCreationService service, JobOptions options, boolean annotationTagAllowed) {
    var builder =
        new DefaultRecurringJobBuilder(
            "0 * * * * ?",
            ZoneOffset.UTC,
            DefaultJobCreationServiceRecurringReconciliationTest::noopTask,
            service,
            annotationTagAllowed);
    builder.withBusinessKey(BUSINESS_KEY);
    builder.withOptions(options);
    return builder;
  }

  @Test
  void submitRecurringPersistsAndReconcilesMisfirePolicyWithoutResettingSchedule() {
    FakeRecurringJobStore store = new FakeRecurringJobStore();
    MutableClock clock = new MutableClock(START);
    DefaultJobCreationService service = newService(store, clock);

    submit(
        service,
        "0 * * * * ?",
        ZoneOffset.UTC,
        JobOptions.defaults(),
        BUSINESS_KEY,
        RecurringMisfirePolicy.skip());
    Instant originalNextFire = store.onlyDefinition().nextFire();

    submit(
        service,
        "0 * * * * ?",
        ZoneOffset.UTC,
        JobOptions.defaults(),
        BUSINESS_KEY,
        RecurringMisfirePolicy.fireOnce());

    assertEquals(RecurringMisfirePolicy.fireOnce(), store.onlyDefinition().misfirePolicy());
    assertEquals(originalNextFire, store.onlyDefinition().nextFire());
    assertEquals(1, store.updateCount());
  }

  @Test
  void submitRecurringChangesTheOverlapPolicyWithoutResettingSchedule() {
    FakeRecurringJobStore store = new FakeRecurringJobStore();
    MutableClock clock = new MutableClock(START);
    DefaultJobCreationService service = newService(store, clock);
    UUID id = registration(service, JobOptions.defaults()).submit().id();
    Instant originalNextFire = store.onlyDefinition().nextFire();
    assertEquals(RecurringOverlapPolicy.ALLOW, store.onlyDefinition().overlapPolicy());
    clock.advance(Duration.ofMinutes(30));

    int updates = 0;
    for (var policy : List.of(RecurringOverlapPolicy.SKIP, RecurringOverlapPolicy.ALLOW)) {
      RecurringJobBuilder changed = registration(service, JobOptions.defaults());
      assertEquals(id, changed.withOverlapPolicy(policy).submit().id());
      assertEquals(policy, store.onlyDefinition().overlapPolicy());
      assertEquals(++updates, store.updateCount());

      RecurringJobBuilder unchanged = registration(service, JobOptions.defaults());
      assertEquals(id, unchanged.withOverlapPolicy(policy).submit().id());
      assertEquals(updates, store.updateCount(), "an unchanged policy writes nothing");
    }
    assertEquals(originalNextFire, store.onlyDefinition().nextFire());
    assertEquals(1, store.createCount());
  }

  @Test
  void submitRecurringRefusesToSkipWhenTheStoreCannotDoIt() {
    FakeRecurringJobStore store = new FakeRecurringJobStore();
    store.canSkip = false;
    DefaultJobCreationService service = newService(store, new MutableClock(START));

    assertEquals(
        "Recurring job uses overlap policy SKIP but the store does not support it",
        assertThrows(
                UnsupportedOperationException.class,
                () ->
                    registration(service, JobOptions.defaults())
                        .withOverlapPolicy(RecurringOverlapPolicy.SKIP)
                        .submit())
            .getMessage());
    assertEquals(0, store.createCount());

    registration(service, JobOptions.defaults()).submit();
    assertThrows(
        UnsupportedOperationException.class,
        () ->
            registration(service, JobOptions.defaults())
                .withOverlapPolicy(RecurringOverlapPolicy.SKIP)
                .submit());
    assertEquals(RecurringOverlapPolicy.ALLOW, store.onlyDefinition().overlapPolicy());
    assertEquals(0, store.updateCount());
  }

  @Test
  void submitRecurringAddsChangesAndRemovesTheResourceWithoutResettingSchedule() {
    FakeRecurringJobStore store = new FakeRecurringJobStore();
    MutableClock clock = new MutableClock(START);
    DefaultJobCreationService service =
        newService(store, clock, permitStoreWithLimits("export", "report"));
    UUID id = registration(service, JobOptions.defaults()).submit().id();
    Instant originalNextFire = store.onlyDefinition().nextFire();
    assertNull(store.onlyDefinition().resourceName());
    clock.advance(Duration.ofMinutes(30));

    int updates = 0;
    for (String resource : Arrays.asList("export", "report", null)) {
      RecurringJobBuilder changed = registration(service, JobOptions.defaults());
      assertEquals(id, changed.withResource(resource).submit().id());
      assertEquals(resource, store.onlyDefinition().resourceName());
      assertEquals(++updates, store.updateCount());

      RecurringJobBuilder unchanged = registration(service, JobOptions.defaults());
      assertEquals(id, unchanged.withResource(resource).submit().id());
      assertEquals(updates, store.updateCount(), "an unchanged resource writes nothing");
    }
    assertEquals(originalNextFire, store.onlyDefinition().nextFire());
    assertEquals(1, store.createCount());
  }

  @Test
  void submitRecurringStoresTheResourceOfANewSchedule() {
    FakeRecurringJobStore store = new FakeRecurringJobStore();
    DefaultJobCreationService service =
        newService(store, new MutableClock(START), permitStoreWithLimits("export"));

    registration(service, JobOptions.defaults()).withResource(" export ").submit();

    assertEquals("export", store.onlyDefinition().resourceName());
  }

  @Test
  void submitRecurringWithAnUnknownResourceKeepsTheStoredSchedule() {
    FakeRecurringJobStore store = new FakeRecurringJobStore();
    DefaultJobCreationService service =
        newService(store, new MutableClock(START), permitStoreWithLimits("export"));

    assertEquals(
        "missing",
        assertThrows(
                ResourceNotConfiguredException.class,
                () -> registration(service, JobOptions.defaults()).withResource("missing").submit())
            .resourceName());
    assertEquals(0, store.size());

    registration(service, JobOptions.defaults()).withResource("export").submit();
    RecurringJobDefinition stored = store.onlyDefinition();
    assertThrows(
        ResourceNotConfiguredException.class,
        () -> registration(service, JobOptions.defaults()).withResource("missing").submit());
    assertEquals(stored, store.onlyDefinition());
    assertEquals(0, store.updateCount());
  }

  @Test
  void submitRecurringWithAResourceNeedsThePermitCapability() {
    FakeRecurringJobStore store = new FakeRecurringJobStore();
    DefaultJobCreationService service = newService(store, new MutableClock(START));

    assertEquals(
        "Recurring job declares resource 'export' but the store does not advertise the"
            + " ResourcePermitStore capability; resource concurrency gating cannot be enforced",
        assertThrows(
                UnsupportedOperationException.class,
                () -> registration(service, JobOptions.defaults()).withResource("export").submit())
            .getMessage());
    assertEquals(0, store.size());

    registration(service, JobOptions.defaults()).withResource(" ").submit();
    assertNull(store.onlyDefinition().resourceName());
  }

  @Test
  void submitRecurring_keepsBusinessKeyConflict_whenSingleJobOwnsReservation() {
    FakeRecurringJobStore store = new FakeRecurringJobStore();
    store.reserveForSingleJob(BUSINESS_KEY);
    DefaultJobCreationService service = newService(store, new MutableClock(START));

    assertThrows(
        RatchetTransientStoreException.class,
        () -> submit(service, "0 * * * * ?", ZoneOffset.UTC, JobOptions.defaults(), BUSINESS_KEY));
    assertEquals(0, store.size());
  }

  @Test
  void submitRecurring_reconcilesAfterCreateRace_whenBusinessKeyInsertLoses() {
    FakeRecurringJobStore store = new FakeRecurringJobStore();
    MutableClock clock = new MutableClock(START);
    DefaultJobCreationService service = newService(store, clock);
    RecurringJobDefinition winner =
        existingDefinition(UUID.randomUUID(), BUSINESS_KEY, "0 0 8 * * ?", START.plusSeconds(120));
    store.failNextCreateWithRecurringWinner(winner);

    UUID id =
        registration(service, JobOptions.defaults()).withTags(List.of("billing")).submit().id();

    assertEquals(winner.id(), id);
    assertEquals(1, store.size());
    assertEquals(1, store.updateCount());
    assertEquals("0 * * * * ?", store.onlyDefinition().cronExpr());
    assertEquals(Set.of("billing"), store.tagsById.get(id));
  }

  @ParameterizedTest
  @CsvSource({
    "America/Chicago, 2026-11-01T06:45:00Z, 2026-11-02T07:30:00Z",
    "Europe/London, 2026-10-25T00:45:00Z, 2026-10-26T01:30:00Z"
  })
  void submitRecurring_skipsRepeatedLocalTime_whenFirstSubmittedDuringOverlap(
      String zoneName, String now, String expectedNextFire) {
    FakeRecurringJobStore store = new FakeRecurringJobStore();
    DefaultJobCreationService service =
        newService(store, Clock.fixed(Instant.parse(now), ZoneOffset.UTC));

    submit(service, "0 30 1 ? * *", ZoneId.of(zoneName), JobOptions.defaults(), BUSINESS_KEY);

    assertEquals(Instant.parse(expectedNextFire), store.onlyDefinition().nextFire());
    assertEquals(1, store.createCount());
  }

  @ParameterizedTest
  @CsvSource({"0 0 1 ? * *, America/Chicago", "0 30 1 ? * *, UTC"})
  void submitRecurring_skipsRepeatedLocalTime_whenCronOrZoneChangesDuringOverlap(
      String originalCron, String originalZone) {
    FakeRecurringJobStore store = new FakeRecurringJobStore();
    DefaultJobCreationService service =
        newService(store, Clock.fixed(Instant.parse("2026-11-01T06:45:00Z"), ZoneOffset.UTC));
    UUID originalId =
        submit(service, originalCron, ZoneId.of(originalZone), JobOptions.defaults(), BUSINESS_KEY)
            .id();

    JobHandle updated =
        submit(
            service,
            "0 30 1 ? * *",
            ZoneId.of("America/Chicago"),
            JobOptions.defaults(),
            BUSINESS_KEY);

    assertEquals(originalId, updated.id());
    assertEquals(1, store.updateCount());
    assertEquals(Instant.parse("2026-11-02T07:30:00Z"), store.onlyDefinition().nextFire());
  }

  @Test
  void submitRecurring_skipsRepeatedLocalTime_afterCancelByBusinessKey() {
    FakeRecurringJobStore store = new FakeRecurringJobStore();
    ZoneId zone = ZoneId.of("America/Chicago");
    DefaultJobCreationService service =
        newService(store, Clock.fixed(Instant.parse("2026-11-01T06:00:00Z"), ZoneOffset.UTC));
    UUID originalId =
        submit(service, "0 30 1 ? * *", zone, JobOptions.defaults(), BUSINESS_KEY).id();
    assertEquals(Instant.parse("2026-11-01T06:30:00Z"), store.onlyDefinition().nextFire());
    assertTrue(store.cancelRecurringJobByBusinessKey(BUSINESS_KEY));
    service = newService(store, Clock.fixed(Instant.parse("2026-11-01T06:45:00Z"), ZoneOffset.UTC));

    JobHandle replacement =
        submit(service, "0 30 1 ? * *", zone, JobOptions.defaults(), BUSINESS_KEY);

    assertNotEquals(originalId, replacement.id());
    assertEquals(2, store.createCount());
    assertEquals(Instant.parse("2026-11-02T07:30:00Z"), store.onlyDefinition().nextFire());
  }

  private static JobHandle submit(
      DefaultJobCreationService service,
      String cron,
      ZoneId zone,
      JobOptions options,
      String businessKey) {
    return submit(service, cron, zone, options, businessKey, RecurringMisfirePolicy.defaults());
  }

  private static JobHandle submit(
      DefaultJobCreationService service,
      String cron,
      ZoneId zone,
      JobOptions options,
      String businessKey,
      RecurringMisfirePolicy misfirePolicy) {
    DefaultRecurringJobBuilder builder =
        new DefaultRecurringJobBuilder(
            cron, zone, DefaultJobCreationServiceRecurringReconciliationTest::noopTask, service);
    builder.withOptions(options);
    builder.withBusinessKey(businessKey);
    builder.withMisfirePolicy(misfirePolicy);
    return builder.submit();
  }

  private static ResourcePermitStore permitStoreWithLimits(String... resources) {
    ResourcePermitStore permits = mock(ResourcePermitStore.class);
    for (String resource : resources) {
      when(permits.findResourceLimit(resource))
          .thenReturn(Optional.of(ResourceLimit.of(resource, 1)));
    }
    return permits;
  }

  private static DefaultJobCreationService newService(
      RecurringJobStore recurringJobStore, Clock clock) {
    return newService(recurringJobStore, clock, null);
  }

  private static DefaultJobCreationService newService(
      RecurringJobStore recurringJobStore, Clock clock, ResourcePermitStore permitStore) {
    return new DefaultJobCreationService(
        mock(BatchService.class),
        mock(JobCrudStore.class),
        mock(JobBulkStore.class),
        mock(BatchStore.class),
        mock(TagStore.class),
        mock(WorkflowConditionStore.class),
        recurringJobStore,
        new NoopJobWakeupService(),
        mock(RecurringScheduler.class),
        new DefaultJobInvocationResolver(),
        new JobPayloadInputValidator(),
        null,
        null,
        null,
        null,
        null,
        null,
        clock,
        true,
        permitStore,
        null,
        new JakartaAfterCommitRegistrar(),
        new DefaultErrorSanitizer());
  }

  private static RecurringJobDefinition existingDefinition(
      UUID id, String businessKey, String cron, Instant nextFire) {
    JobOptions options = JobOptions.defaults();
    return new RecurringJobDefinition(
        id,
        cron,
        "UTC",
        nextFire,
        false,
        null,
        options.priority().persistedCode(),
        options.maxRetries(),
        options.backoffPolicy(),
        (int) options.backoffParam().toMillis(),
        options.timeoutSec(),
        new JobPayload(
            DefaultJobCreationServiceRecurringReconciliationTest.class.getName(),
            "noopTask",
            "()V",
            true,
            List.of(),
            null),
        null,
        null,
        businessKey,
        null,
        null,
        START,
        null,
        false,
        RecurringMisfirePolicy.defaults(),
        RecurringOverlapPolicy.ALLOW);
  }

  private static final class NoopJobWakeupService extends JobWakeupService {
    @Override
    public void notify(JobPriority priority, boolean immediate, String executionTarget) {}

    @Override
    public void notifyIfNeeded(
        JobExecutionType jobType, JobPriority priority, Duration delay, String executionTarget) {}
  }

  private static final class MutableClock extends Clock {
    private Instant instant;

    private MutableClock(Instant instant) {
      this.instant = instant;
    }

    private void advance(Duration duration) {
      instant = instant.plus(duration);
    }

    @Override
    public ZoneId getZone() {
      return ZoneOffset.UTC;
    }

    @Override
    public Clock withZone(ZoneId zone) {
      return Clock.fixed(instant, zone);
    }

    @Override
    public Instant instant() {
      return instant;
    }
  }

  private static final class FakeRecurringJobStore implements RecurringJobStore {
    private boolean canSkip = true;

    @Override
    public boolean supportsOverlapPolicy(RecurringOverlapPolicy policy) {
      return policy == RecurringOverlapPolicy.ALLOW || canSkip;
    }

    @Override
    public Set<UUID> commitRecurringExecutions(List<RecurringExecutionPlan> plans) {
      throw new UnsupportedOperationException("Registration-only test fixture");
    }

    @Override
    public List<RecurringJobDefinition> searchRecurring(JobFilter filter, int limit, int offset) {
      throw new UnsupportedOperationException("Query not used by creation fixture");
    }

    @Override
    public List<StoredRecurringJob> searchStoredRecurring(JobFilter filter, int limit, int offset) {
      throw new UnsupportedOperationException("Query not used by creation fixture");
    }

    @Override
    public long countRecurring(JobFilter filter) {
      throw new UnsupportedOperationException("Query not used by creation fixture");
    }

    private final Map<String, RecurringJobDefinition> definitionsByBusinessKey =
        new LinkedHashMap<>();
    private final Set<String> singleJobBusinessKeys = new HashSet<>();

    private RecurringJobDefinition raceWinner;
    private int createCount;
    private int updateCount;
    private int preservedTargetUpdates;
    private final Map<UUID, Set<String>> tagsById = new LinkedHashMap<>();
    private int tagReplacements;
    private Instant advanceAfterLookup;
    private Runnable beforeTagReplacement;

    private int size() {
      return definitionsByBusinessKey.size();
    }

    private int createCount() {
      return createCount;
    }

    private int updateCount() {
      return updateCount;
    }

    private RecurringJobDefinition onlyDefinition() {
      return new ArrayList<>(definitionsByBusinessKey.values()).get(0);
    }

    private void seedStoredExecutionTarget(String executionTarget) {
      seedStoredFields(executionTarget, onlyDefinition().nextFire());
    }

    private void seedStoredFields(String executionTarget, Instant nextFire) {
      var existing = onlyDefinition();
      definitionsByBusinessKey.put(
          existing.businessKey(), withTargetAndNextFire(existing, executionTarget, nextFire));
    }

    private static RecurringJobDefinition withTargetAndNextFire(
        RecurringJobDefinition definition, String executionTarget, Instant nextFire) {
      return new RecurringJobDefinition(
          definition.id(),
          definition.cronExpr(),
          definition.zoneId(),
          nextFire,
          definition.paused(),
          definition.pausedAt(),
          definition.priority(),
          definition.maxRetries(),
          definition.backoffPolicy(),
          definition.backoffParamMs(),
          definition.timeoutSec(),
          definition.payload(),
          definition.onSuccessPayload(),
          definition.onFailurePayload(),
          definition.businessKey(),
          definition.resourceName(),
          executionTarget,
          definition.createdAt(),
          definition.callerPrincipal(),
          definition.encryptedPayload(),
          definition.misfirePolicy(),
          definition.overlapPolicy());
    }

    private void reserveForSingleJob(String businessKey) {
      singleJobBusinessKeys.add(businessKey);
    }

    private void failNextCreateWithRecurringWinner(RecurringJobDefinition definition) {
      raceWinner = definition;
    }

    @Override
    public synchronized UUID createRecurring(RecurringJobDefinition definition, List<String> tags) {
      createCount++;
      String businessKey = definition.businessKey();
      if (raceWinner != null) {
        definitionsByBusinessKey.put(raceWinner.businessKey(), raceWinner);
        raceWinner = null;
        throw activeBusinessKey(definition.id());
      }
      if (singleJobBusinessKeys.contains(businessKey)
          || definitionsByBusinessKey.containsKey(businessKey)) {
        throw activeBusinessKey(definition.id());
      }
      definitionsByBusinessKey.put(businessKey, definition);
      tagsById.put(definition.id(), Set.copyOf(tags));
      return definition.id();
    }

    @Override
    public synchronized boolean updateRecurringPreservingExecutionTarget(
        UUID id, RecurringJobDefinition definition, List<String> tags) {
      preservedTargetUpdates++;
      var existing = getRecurring(id).orElse(null);
      if (existing == null) {
        return false;
      }
      return updateRecurring(
          id,
          withTargetAndNextFire(definition, existing.executionTarget(), definition.nextFire()),
          tags);
    }

    @Override
    public synchronized boolean updateRecurring(
        UUID id, RecurringJobDefinition definition, List<String> tags) {
      Optional<RecurringJobDefinition> existing = getRecurring(id);
      if (existing.isEmpty()) {
        return false;
      }
      updateCount++;
      tagsById.put(id, Set.copyOf(tags));
      var stored = existing.get();
      boolean sameSchedule =
          stored.cronExpr().equals(definition.cronExpr())
              && stored.zoneId().equals(definition.zoneId());
      definitionsByBusinessKey.put(
          definition.businessKey(),
          withTargetAndNextFire(
              definition,
              definition.executionTarget(),
              sameSchedule ? stored.nextFire() : definition.nextFire()));
      return true;
    }

    @Override
    public synchronized Optional<RecurringJobDefinition> replaceRecurringTags(
        RecurringJobDefinition expected, List<String> tags) {
      UUID id = expected.id();
      if (beforeTagReplacement != null) {
        Runnable otherNode = beforeTagReplacement;
        beforeTagReplacement = null;
        otherNode.run();
      }
      Optional<RecurringJobDefinition> existing = getRecurring(id);
      if (existing.filter(expected::sameTemplate).isPresent()) {
        tagReplacements++;
        tagsById.put(id, Set.copyOf(tags));
      }
      return existing;
    }

    @Override
    public synchronized Optional<RecurringJobDefinition> getRecurring(UUID id) {
      return definitionsByBusinessKey.values().stream()
          .filter(definition -> definition.id().equals(id))
          .findFirst();
    }

    @Override
    public synchronized Optional<RecurringJobDefinition> findRecurringByBusinessKey(
        String businessKey) {
      var existing = definitionsByBusinessKey.get(businessKey);
      if (existing != null && advanceAfterLookup != null) {
        seedStoredFields(existing.executionTarget(), advanceAfterLookup);
        advanceAfterLookup = null;
      }
      return Optional.ofNullable(existing);
    }

    @Override
    public synchronized List<RecurringJobDefinition> listAll() {
      return List.copyOf(definitionsByBusinessKey.values());
    }

    @Override
    public RecurringClaimScan claimRecurringExecutions(
        int limit,
        String nodeId,
        NodeTagFilter tagFilter,
        Set<String> annotationKeys,
        RecurringScanPosition resumeAfter,
        Predicate<RecurringJobDefinition> accept) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void advanceNextFire(UUID id, Instant nextFire) {
      throw new UnsupportedOperationException();
    }

    @Override
    public Optional<Instant> findEarliestRecurringNextFire(Set<String> annotationKeys) {
      throw new UnsupportedOperationException();
    }

    @Override
    public Set<String> findRecurringAnnotationKeys() {
      throw new UnsupportedOperationException();
    }

    @Override
    public boolean pauseRecurring(UUID id) {
      throw new UnsupportedOperationException();
    }

    @Override
    public boolean resumeRecurring(UUID id) {
      throw new UnsupportedOperationException();
    }

    @Override
    public boolean cancelRecurringAndArchive(UUID id, ArchiveReason reason) {
      throw new UnsupportedOperationException();
    }

    @Override
    public Optional<ArchivedRecurringJob> findArchivedRecurring(UUID id) {
      throw new UnsupportedOperationException();
    }

    @Override
    public int cancelOrphanedRecurringAnnotationJobs(
        Set<String> knownBusinessKeys, Instant nodeStartTime) {
      throw new UnsupportedOperationException();
    }

    @Override
    public int cancelRecurringJobsByTag(String tag) {
      throw new UnsupportedOperationException();
    }

    @Override
    public synchronized boolean cancelRecurringJobByBusinessKey(String businessKey) {
      return definitionsByBusinessKey.remove(businessKey) != null;
    }

    @Override
    public int cancelRecurringJobsByBusinessKeys(Set<String> businessKeys) {
      throw new UnsupportedOperationException();
    }

    private static RatchetTransientStoreException activeBusinessKey(UUID id) {
      return new RatchetTransientStoreException(
          "Active business key in use for recurring master " + id, new RuntimeException("dup"));
    }
  }
}
