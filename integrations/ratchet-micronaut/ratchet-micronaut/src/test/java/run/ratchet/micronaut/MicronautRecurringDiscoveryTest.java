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
package run.ratchet.micronaut;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import io.micronaut.context.annotation.Factory;
import io.micronaut.context.annotation.Primary;
import io.micronaut.context.annotation.Prototype;
import io.micronaut.context.annotation.Requires;
import jakarta.inject.Singleton;
import java.time.Clock;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobContext;
import run.ratchet.api.JobHandle;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.Recurring;
import run.ratchet.api.RecurringJobBuilder;
import run.ratchet.micronaut.internal.RatchetTransactionBoundary;
import run.ratchet.ri.cdi.RecurringMethodInvoker;
import run.ratchet.ri.cdi.RecurringMethods;
import run.ratchet.ri.core.internal.RecurringAnnotationMaintenanceService;
import run.ratchet.ri.core.internal.RecurringRegistrationState;
import run.ratchet.spi.InvocationSubmissionService;
import run.ratchet.spi.StartupCoordinator;
import run.ratchet.store.spi.JobStore;

class MicronautRecurringDiscoveryTest {
  static final AtomicInteger created = new AtomicInteger();

  public interface Contract {
    @Recurring(cron = "0 * * * * ?")
    void run();
  }

  public static class Task implements Contract {
    public Task() {
      created.incrementAndGet();
    }

    public void run() {}
  }

  public static class DirectTask {
    public DirectTask() {
      created.incrementAndGet();
    }

    @Recurring(cron = "0 * * * * ?")
    public void run() {}
  }

  public interface DefaultContract {
    @Recurring(cron = "0 * * * * ?")
    default void run() {}
  }

  public static class DefaultTask implements DefaultContract {}

  public static class OverriddenTask extends DirectTask {
    @Override
    public void run() {}
  }

  @Factory
  @Requires(property = "test.recurring", value = "true")
  static class Tasks {
    @Singleton
    @RatchetTransactionBoundary
    Task task() {
      return new Task();
    }

    @Prototype
    DirectTask directTask() {
      return new DirectTask();
    }

    @Singleton
    DefaultTask defaultTask() {
      return new DefaultTask();
    }
  }

  @Test
  void closestOverrideAndDefaultInterfaceMethodsAreRetainedOnce() throws Exception {
    assertEquals(
        Set.of(OverriddenTask.class.getMethod("run")),
        RecurringMethods.find(OverriddenTask.class).keySet());
    assertEquals(
        Set.of(DefaultContract.class.getMethod("run")),
        RecurringMethods.find(DefaultTask.class).keySet());
  }

  @Test
  void discoveryAndRegistrationDoNotInstantiateLazyOrPrototypeJobs() throws Exception {
    created.set(0);
    try (var context =
        TestContexts.core(Map.of("ratchet.enabled", false, "test.recurring", true))) {
      context.start();
      var submissions = mock(InvocationSubmissionService.class);
      var builder = mock(RecurringJobBuilder.class, RETURNS_SELF);
      when(submissions.scheduleRecurringInvocation(anyString(), any(), any())).thenReturn(builder);
      when(builder.submit()).thenReturn((JobHandle) UUID::randomUUID);
      var invoker = new RecurringMethodInvoker(new MicronautBeanResolver(context), name -> true);
      var discovery =
          new MicronautRecurringDiscovery(
              context,
              submissions,
              mock(JobStore.class),
              mock(RecurringAnnotationMaintenanceService.class),
              invoker,
              mock(StartupCoordinator.class),
              new RecurringRegistrationState(),
              RatchetOptions.defaults(),
              Clock.systemUTC());
      assertEquals(Set.of(Task.class, DirectTask.class, DefaultTask.class), discovery.discover());
      discovery.register();
      verify(builder, times(3)).submit();
      assertEquals(0, created.get());
      invoker.invoke(Task.class.getName(), "run", false);
      invoker.invoke(DirectTask.class.getName(), "run", false);
      invoker.invoke(DirectTask.class.getName(), "run", false);
      // Factory AOP creates both a target and a forwarding proxy via the public constructor.
      // The two prototype invocations each construct one additional target.
      assertEquals(4, created.get());
    }
  }

  public static class Overloads {
    @Recurring(cron = "0 * * * * ?")
    public void run() {}

    @Recurring(cron = "0 * * * * ?")
    public void run(JobContext context) {}
  }

  public static class Base {
    @Recurring(id = "shared", cron = "0 * * * * ?")
    public void run() {}

    @Recurring(cron = "0 * * * * ?")
    public void inherited() {}
  }

  public static class Replacement extends Base {
    @Override
    public void run() {}
  }

  @Factory
  @Requires(property = "test.recurring", value = "overloads")
  static class OverloadsFactory {
    @Singleton
    Overloads overloads() {
      return new Overloads();
    }
  }

  @Factory
  @Requires(property = "test.recurring", value = "both")
  static class BothFactory {
    @Singleton
    Base base() {
      return new Base();
    }

    @Singleton
    Replacement replacement() {
      return new Replacement();
    }
  }

  @Factory
  @Requires(property = "test.recurring", value = "replacement")
  static class ReplacementFactory {
    @Singleton
    Base base() {
      return new Base();
    }

    @Primary
    @Singleton
    Replacement replacement() {
      return new Replacement();
    }
  }

  @Test
  void overloadsWithTheSameIdFailRegistration() {
    var failure =
        assertThrows(
            IllegalStateException.class,
            () -> register("overloads", mock(RecurringJobBuilder.class, RETURNS_SELF)));
    String method = Overloads.class.getName() + ".run";
    for (String part :
        Set.of(
            "Duplicate @Recurring id",
            method + "()",
            method + "(" + JobContext.class.getName() + ")")) {
      assertTrue(failure.getMessage().contains(part), failure.getMessage());
    }
  }

  @Test
  void superclassAndSubclassThatAreBothBeansFailWithTheDuplicateMessage() {
    var failure =
        assertThrows(
            IllegalStateException.class,
            () -> register("both", mock(RecurringJobBuilder.class, RETURNS_SELF)));
    for (String part :
        Set.of(
            "Duplicate @Recurring id 'shared'",
            Base.class.getName() + ".run()",
            Replacement.class.getName() + ".run()")) {
      assertTrue(failure.getMessage().contains(part), failure.getMessage());
    }
  }

  @Test
  void primaryBeanThatReplacesItsSuperclassRegistersEachMethodOnce() {
    var builder = mock(RecurringJobBuilder.class, RETURNS_SELF);
    register("replacement", builder);
    verify(builder).withBusinessKey("shared");
    verify(builder).withBusinessKey(Replacement.class.getName() + ".inherited");
    verify(builder, times(2)).submit();
  }

  @Test
  void startFailsWhenAScheduleCannotBeStored() {
    var builder = mock(RecurringJobBuilder.class, RETURNS_SELF);
    var failure = new IllegalStateException("store unavailable");
    when(builder.withBusinessKey("shared")).thenThrow(failure);

    var thrown = assertThrows(IllegalStateException.class, () -> register("replacement", builder));

    assertEquals("Failed to register @Recurring jobs", thrown.getMessage());
    assertSame(failure, thrown.getCause());
  }

  public static class ResourceTask {
    @Recurring(cron = "0 * * * * ?", resource = "nightly-export")
    public void run() {}
  }

  @Factory
  @Requires(property = "test.recurring", value = "resource")
  static class ResourceFactory {
    @Singleton
    ResourceTask resourceTask() {
      return new ResourceTask();
    }
  }

  @Test
  void registrationPassesTheResourceOfTheAnnotation() {
    var builder = mock(RecurringJobBuilder.class, RETURNS_SELF);
    register("resource", builder);
    verify(builder).withResource("nightly-export");
    verify(builder).submit();
  }

  private static void register(String scenario, RecurringJobBuilder builder) {
    try (var context =
        TestContexts.core(Map.of("ratchet.enabled", false, "test.recurring", scenario))) {
      context.start();
      var submissions = mock(InvocationSubmissionService.class);
      when(submissions.scheduleRecurringInvocation(anyString(), any(), any())).thenReturn(builder);
      when(builder.submit()).thenReturn((JobHandle) UUID::randomUUID);
      new MicronautRecurringDiscovery(
              context,
              submissions,
              mock(JobStore.class),
              mock(RecurringAnnotationMaintenanceService.class),
              new RecurringMethodInvoker(new MicronautBeanResolver(context), name -> true),
              mock(StartupCoordinator.class),
              new RecurringRegistrationState(),
              RatchetOptions.defaults(),
              Clock.systemUTC())
          .register();
    }
  }
}
