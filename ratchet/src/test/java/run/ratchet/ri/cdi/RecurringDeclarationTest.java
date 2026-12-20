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
package run.ratchet.ri.cdi;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static run.ratchet.ri.cdi.RecurringJobProcessorLeaderGateTest.beanFor;
import static run.ratchet.ri.cdi.RecurringJobProcessorLeaderGateTest.mockRecurringJobBuilder;

import jakarta.enterprise.inject.AmbiguousResolutionException;
import jakarta.enterprise.inject.spi.Bean;
import jakarta.enterprise.inject.spi.BeanManager;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import run.ratchet.api.JobContext;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.Recurring;
import run.ratchet.api.RecurringJobBuilder;
import run.ratchet.ri.core.internal.RecurringAnnotationMaintenanceService;
import run.ratchet.ri.core.internal.RecurringRegistrationState;
import run.ratchet.spi.InvocationSubmissionService;
import run.ratchet.store.spi.JobBatchStatusStore;

/** Which ids a node declares, registers and protects from clean-up, and which it rejects. */
class RecurringDeclarationTest {
  private final InvocationSubmissionService submissions = mock(InvocationSubmissionService.class);
  private final RecurringAnnotationMaintenanceService maintenance =
      mock(RecurringAnnotationMaintenanceService.class);
  private final RecurringMethodInvoker invoker = mock(RecurringMethodInvoker.class);
  private final RecurringRegistrationState state = mock(RecurringRegistrationState.class);
  private final RecurringJobBuilder builder = mockRecurringJobBuilder();

  @AfterEach
  void clearDeferFlag() {
    System.clearProperty(RatchetRuntimeStart.DEFER_PROPERTY);
  }

  // Ids kept from clean-up, and ids registered

  @ParameterizedTest
  @ValueSource(classes = {BadCron.class, BadZone.class, BadPriority.class, BadSignature.class})
  void methodThatCannotBeRegisteredKeepsItsStoredSchedule(Class<?> broken) {
    processor(broken, Daily.class).registerRecurringJobs();

    assertEquals(Set.of("broken", "daily"), idsKeptFromCleanup());
    assertEquals(Set.of("daily"), idsRegistered());
  }

  @Test
  void methodWhoseBeanCannotBeResolvedKeepsItsStoredSchedule() {
    doThrow(new IllegalStateException("Cannot uniquely resolve CDI bean"))
        .when(invoker)
        .validateBeanResolvable(any());

    processor(Daily.class).registerRecurringJobs();

    assertEquals(Set.of("daily"), idsKeptFromCleanup());
    assertEquals(Set.of(), idsRegistered());
  }

  @Test
  void disabledMethodIsNeitherRegisteredNorKept() {
    processor(Disabled.class, Daily.class).registerRecurringJobs();

    assertEquals(Set.of("daily"), idsKeptFromCleanup());
    assertEquals(Set.of("daily"), idsRegistered());
  }

  // Duplicate ids

  @Test
  void overloadsWithTheSameDefaultIdAreRejected() {
    String id = Overloads.class.getName() + ".run";

    assertRejected(
        processor(Overloads.class), "'" + id + "'", id + "()", id + "(" + contextType() + ")");
  }

  @Test
  void duplicateIsRejectedEvenWhenOneMethodHasAnInvalidSignature() {
    String method = InvalidOverload.class.getName() + ".run";

    assertRejected(processor(InvalidOverload.class), method + "()", method + "(java.lang.String)");
  }

  @Test
  void twoBeansWithTheSameExplicitIdAreRejected() {
    assertRejected(
        processor(Daily.class, AlsoDaily.class),
        "'daily'",
        Daily.class.getName() + ".run()",
        AlsoDaily.class.getName() + ".run()");
  }

  @Test
  void disabledMethodMayShareAnId() {
    processor(Daily.class, DisabledDaily.class).registerRecurringJobs();

    assertEquals(Set.of("daily"), idsRegistered());
  }

  @Test
  void superclassAndSubclassThatAreBothBeansAreRejected() {
    // A lookup by Base finds two beans here, so each class keeps its own.
    assertRejected(
        processor(Base.class, Replacement.class),
        "'shared'",
        Base.class.getName() + ".run()",
        Replacement.class.getName() + ".run()");
  }

  @Test
  void beanThatReplacesItsSuperclassIsRegisteredOnce() {
    processor(Map.of(Base.class, Replacement.class), Base.class, Replacement.class)
        .registerRecurringJobs();

    assertEquals(Set.of("shared"), idsRegistered());
    verify(builder).submit();
    verify(submissions).scheduleRecurringInvocation(eq(OVERRIDE_CRON), any(ZoneId.class), any());
  }

  @Test
  void inheritedMethodOfAReplacedBeanIsRegisteredOnceUnderItsDefaultId() {
    processor(Map.of(Parent.class, Child.class), Parent.class, Child.class).registerRecurringJobs();

    assertEquals(Set.of(Child.class.getName() + ".run"), idsRegistered());
    assertEquals(Set.of(Child.class.getName() + ".run"), idsKeptFromCleanup());
  }

  @Test
  void replacementThatDisablesTheMethodStopsTheSchedule() {
    // Spring and Micronaut leave out a class that has only disabled methods.
    processor(Map.of(Parent.class, DisabledChild.class), Parent.class, DisabledChild.class)
        .registerRecurringJobs();

    assertEquals(Set.of(), idsRegistered());
    assertEquals(Set.of(), idsKeptFromCleanup());
  }

  @Test
  void replacementWithASecondMethodUnderTheSameIdIsRejected() {
    assertRejected(
        processor(Map.of(Base.class, ExtraMethod.class), Base.class, ExtraMethod.class),
        ExtraMethod.class.getName() + ".extra()");
  }

  @Test
  void twoBeansReplacedByProducersOfOneFactoryAreRejected() {
    assertRejected(
        processor(
            Map.of(Daily.class, Factory.class, AlsoDaily.class, Factory.class),
            Daily.class,
            AlsoDaily.class,
            Factory.class),
        "'daily'");
  }

  // When the check runs

  @Test
  void duplicateStopsStartupBeforeAnythingIsResolvedOrStored() {
    var processor = processor(Overloads.class);

    assertThrows(IllegalStateException.class, () -> processor.validateOnStartup(new Object()));
    assertThrows(
        IllegalStateException.class,
        () -> processor.validateOnRuntimeStart(new RatchetRuntimeStart()));
    verifyNoInteractions(invoker, submissions, maintenance, state);
  }

  @Test
  void startupCheckWaitsForTheRuntimeStartEventWhenStartIsDeferred() {
    System.setProperty(RatchetRuntimeStart.DEFER_PROPERTY, "true");
    var processor = processor(Overloads.class);

    processor.validateOnStartup(new Object());

    assertThrows(
        IllegalStateException.class,
        () -> processor.validateOnRuntimeStart(new RatchetRuntimeStart()));
  }

  private void assertRejected(RecurringJobProcessor processor, String... parts) {
    var failure = assertThrows(IllegalStateException.class, processor::registerRecurringJobs);
    for (String part : parts) {
      assertTrue(failure.getMessage().contains(part), failure.getMessage());
    }
    verify(builder, never()).submit();
    verifyNoInteractions(maintenance, state);
  }

  @SuppressWarnings("unchecked")
  private Set<String> idsKeptFromCleanup() {
    ArgumentCaptor<Set<String>> ids = ArgumentCaptor.forClass(Set.class);
    verify(maintenance).cancelOrphanedRecurringAnnotationJobs(ids.capture(), any());
    return ids.getValue();
  }

  @SuppressWarnings("unchecked")
  private Set<String> idsRegistered() {
    ArgumentCaptor<Set<String>> ids = ArgumentCaptor.forClass(Set.class);
    verify(state).publish(ids.capture());
    return ids.getValue();
  }

  private static String contextType() {
    return JobContext.class.getName();
  }

  private RecurringJobProcessor processor(Class<?>... beanClasses) {
    return processor(Map.of(), beanClasses);
  }

  /** Follows CDI lookup: a class matches its subclasses, and only a replacement settles a tie. */
  private RecurringJobProcessor processor(
      Map<Class<?>, Class<?>> replacements, Class<?>... beanClasses) {
    when(submissions.scheduleRecurringInvocation(any(), any(), any())).thenReturn(builder);
    Map<Class<?>, Bean<?>> beans = new HashMap<>();
    for (Class<?> type : beanClasses) beans.put(type, beanFor(type));
    var beanManager = mock(BeanManager.class);
    when(beanManager.getBeans(any(), any()))
        .thenAnswer(
            call -> {
              Class<?> type = call.getArgument(0);
              return beans.entrySet().stream()
                  .filter(bean -> type.isAssignableFrom(bean.getKey()))
                  .map(Map.Entry::getValue)
                  .collect(Collectors.toSet());
            });
    when(beanManager.resolve(any()))
        .thenAnswer(
            call -> {
              Set<Bean<?>> candidates = new HashSet<>(call.<Set<Bean<?>>>getArgument(0));
              replacements.forEach(
                  (replaced, by) -> {
                    if (candidates.remove(beans.get(replaced))) candidates.add(beans.get(by));
                  });
              if (candidates.size() > 1) {
                throw new AmbiguousResolutionException(Arrays.toString(beanClasses));
              }
              return candidates.iterator().next();
            });
    return new RecurringJobProcessor(
        submissions,
        mock(JobBatchStatusStore.class),
        maintenance,
        beanManager,
        invoker,
        null,
        state,
        RatchetOptions.builder()
            .recurring(recurring -> recurring.deleteUndeclaredOnStartup(true))
            .build(),
        Set.of(),
        Clock.fixed(Instant.parse("2026-05-12T12:00:00Z"), ZoneOffset.UTC));
  }

  private static final String CRON = "0 0 2 * * ?";
  private static final String OVERRIDE_CRON = "0 0 3 * * ?";

  static class Daily {
    @Recurring(id = "daily", cron = CRON)
    public void run() {}
  }

  static class AlsoDaily {
    @Recurring(id = "daily", cron = CRON)
    public void run() {}
  }

  static class Factory {}

  static class DisabledDaily {
    @Recurring(id = "daily", cron = CRON, enabled = false)
    public void run() {}
  }

  static class Disabled {
    @Recurring(id = "off", cron = CRON, enabled = false)
    public void run() {}
  }

  static class BadCron {
    @Recurring(id = "broken", cron = "every day")
    public void run() {}
  }

  static class BadZone {
    @Recurring(id = "broken", cron = CRON, zone = "Mars/Olympus")
    public void run() {}
  }

  static class BadPriority {
    @Recurring(id = "broken", cron = CRON, priority = 99)
    public void run() {}
  }

  static class BadSignature {
    @Recurring(id = "broken", cron = CRON)
    void run() {}
  }

  static class Overloads {
    @Recurring(cron = CRON)
    public void run() {}

    @Recurring(cron = CRON)
    public void run(JobContext context) {}
  }

  static class InvalidOverload {
    @Recurring(cron = CRON)
    public void run() {}

    @Recurring(cron = CRON)
    public void run(String value) {}
  }

  static class Base {
    @Recurring(id = "shared", cron = CRON)
    public void run() {}
  }

  static class Replacement extends Base {
    @Override
    @Recurring(id = "shared", cron = OVERRIDE_CRON)
    public void run() {}
  }

  static class Parent {
    @Recurring(cron = CRON)
    public void run() {}
  }

  static class Child extends Parent {}

  static class DisabledChild extends Parent {
    @Recurring(cron = CRON, enabled = false)
    @Override
    public void run() {}
  }

  static class ExtraMethod extends Base {
    @Recurring(id = "shared", cron = CRON)
    public void extra() {}
  }
}
