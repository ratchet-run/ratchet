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
package run.ratchet.ri.cdi.internal;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import jakarta.annotation.Priority;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.context.Initialized;
import jakarta.enterprise.event.Observes;
import jakarta.interceptor.Interceptor;
import jakarta.transaction.Transactional;
import jakarta.transaction.Transactional.TxType;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.RatchetOptions.EncryptionOptions;
import run.ratchet.api.Recurring;
import run.ratchet.api.exception.EncryptionConfigurationException;
import run.ratchet.ri.cdi.CdiRuntimeContextInstallation;
import run.ratchet.ri.cdi.EncryptionInstaller;
import run.ratchet.ri.cdi.PayloadMaskingPolicyInstaller;
import run.ratchet.ri.cdi.PayloadSecuritySettings;
import run.ratchet.ri.cdi.RatchetLifecycle;
import run.ratchet.ri.cdi.RatchetProducer;
import run.ratchet.ri.cdi.RecurringJobProcessor;
import run.ratchet.ri.cdi.RecurringMethodInvoker;
import run.ratchet.ri.cdi.SpiBindingLogger;
import run.ratchet.ri.cdi.internal.DefaultRatchetLifecycle.State;
import run.ratchet.ri.cdi.internal.EngineSlot.Status;
import run.ratchet.ri.core.DefaultInvocationSubmissionService;
import run.ratchet.ri.core.DefaultJobCreationService;
import run.ratchet.ri.core.DefaultJobSchedulerService;
import run.ratchet.ri.core.JobExecutorService;
import run.ratchet.ri.core.RecurringScheduler;
import run.ratchet.ri.core.internal.JobWakeupService;
import run.ratchet.ri.payload.DefaultJobInvocationResolver;
import run.ratchet.ri.security.CallerPrincipalProvider;
import run.ratchet.ri.security.CallerPrincipalResolution;
import run.ratchet.ri.security.DefaultErrorSanitizer;
import run.ratchet.ri.security.JobPayloadInputValidator;
import run.ratchet.ri.testsupport.EncryptionTestKit;
import run.ratchet.spi.AfterCommitRegistrar;
import run.ratchet.spi.ExecutorProvider;
import run.ratchet.spi.InvocationJobBuilder;
import run.ratchet.spi.JobInvocation;
import run.ratchet.spi.PayloadSerializer;
import run.ratchet.spi.SchedulerLifecycleHook;
import run.ratchet.store.converter.EncryptionHolder;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.store.spi.SignalStore;
import run.ratchet.store.util.EncryptionEnvelope;

class DefaultRatchetLifecycleTest {
  private final RatchetLifecycle runtime = mock(RatchetLifecycle.class);
  private final Runnable configureTimeout = mock(Runnable.class);
  private final RecurringJobProcessor recurring = mock(RecurringJobProcessor.class);
  private final EncryptionInstaller encryption = mock(EncryptionInstaller.class);
  private final RatchetProducer producer = mock(RatchetProducer.class);
  private final PayloadMaskingPolicyInstaller masking = mock(PayloadMaskingPolicyInstaller.class);
  private final SpiBindingLogger bindings = mock(SpiBindingLogger.class);
  private final StartupReadiness readiness = mock(StartupReadiness.class);
  private final CdiRuntimeContextInstallation installation =
      mock(CdiRuntimeContextInstallation.class);
  private final JobExecutorService executor = mock(JobExecutorService.class);
  private final RatchetLifecycle proxy = mock(RatchetLifecycle.class);
  private final JobStore store = mock(JobStore.class);
  private final Logger logger = Logger.getLogger(DefaultRatchetLifecycle.class.getName());
  private final String app = UUID.randomUUID().toString();
  private final List<LogRecord> warnings = new CopyOnWriteArrayList<>();
  private final List<LogRecord> errors = new CopyOnWriteArrayList<>();
  private final Handler handler =
      new Handler() {
        @Override
        public void publish(LogRecord record) {
          if (record.getLevel().equals(Level.WARNING)) warnings.add(record);
          if (record.getLevel().equals(Level.SEVERE)) errors.add(record);
        }

        @Override
        public void flush() {}

        @Override
        public void close() {}
      };
  private final ManualWatchdog watchdog = new ManualWatchdog();
  private DefaultRatchetLifecycle lifecycle;

  private static final class ManualWatchdog implements WatchdogScheduler {
    private Runnable task;
    private boolean cancelled;

    @Override
    public Runnable schedule(Runnable task, Duration delay) {
      assertEquals(Duration.ofSeconds(30), delay);
      assertTrue(this.task == null, "The alarm must be scheduled once");
      this.task = task;
      return () -> cancelled = true;
    }

    void fire() {
      // A timer task may already have been dispatched when cancellation occurs.
      task.run();
    }
  }

  @BeforeEach
  void setUp() {
    logger.addHandler(handler);
    when(encryption.settings(null)).thenReturn(PayloadSecuritySettings.NONE);
    configure(Duration.ofSeconds(5));
  }

  private void configure(Duration timeout) {
    lifecycle =
        new DefaultRatchetLifecycle(runtime, configureTimeout, timeout, watchdog) {
          @Override
          String applicationName() {
            return app;
          }
        };
    lifecycle.recurring = recurring;
    lifecycle.encryption = encryption;
    lifecycle.producer = producer;
    lifecycle.masking = masking;
    lifecycle.bindings = bindings;
    lifecycle.readiness = readiness;
    lifecycle.runtimeInstallation = installation;
    lifecycle.jobExecutor = executor;
  }

  @AfterEach
  void stop() {
    logger.removeHandler(handler);
    lifecycle.onShutdown();
  }

  @Test
  void bothStartupPathsSuspendTransactions() throws Exception {
    assertEquals(
        TxType.NOT_SUPPORTED,
        DefaultRatchetLifecycle.class
            .getMethod("start")
            .getAnnotation(Transactional.class)
            .value());
    assertEquals(
        TxType.NOT_SUPPORTED,
        DefaultRatchetLifecycle.class
            .getDeclaredMethod("autoStart")
            .getAnnotation(Transactional.class)
            .value());
    var event =
        RatchetAutoStart.class.getDeclaredMethod("onStartup", Object.class).getParameters()[0];
    assertTrue(event.isAnnotationPresent(Observes.class));
    assertEquals(
        Interceptor.Priority.APPLICATION + 498, event.getAnnotation(Priority.class).value());
    assertEquals(ApplicationScoped.class, event.getAnnotation(Initialized.class).value());
  }

  @Test
  void matchingFollowerSubmitsAndItsShutdownLeavesTheEngineRunning() {
    var engine = mock(RatchetLifecycle.class);
    var first =
        new DefaultRatchetLifecycle(engine, () -> {}, Duration.ofSeconds(5), watchdog) {
          @Override
          String applicationName() {
            return app;
          }
        };
    try {
      first.start();
      lifecycle.autoStart();
      lifecycle.autoStart();
      lifecycle.start();
      acceptJobs();
      job().submit();
      verify(store).create(any());
      lifecycle.onShutdown();
      assertThrows(IllegalStateException.class, job()::submit);
      first.startGate(proxy).requireStarted();

      verify(engine).start();
      verifyNoMoreInteractions(engine);
      verify(recurring).validateDeclarations();
      verify(masking).beanClass();
      verify(encryption).settings(null);
      verifyNoMoreInteractions(recurring, encryption, masking);
      verifyNoInteractions(
          runtime, installation, proxy, configureTimeout, producer, bindings, readiness);
      assertFalse(lifecycle.watchdogArmed());
      assertEquals(1, warnings.size());
      assertTrue(
          warnings.get(0).getMessage().contains("fish.payara.ear-combined-cdi-deployment=true"));
    } finally {
      first.onShutdown();
    }
  }

  @Test
  void earlyFollowerRejectsSignalsAndJobsBeforeSerializationOrStorage() {
    var slot = EngineRegistry.claim(app).slot();
    var signals = mock(SignalStore.class);
    var serializer = mock(PayloadSerializer.class);
    var scheduler = scheduler(signals, serializer);
    try {
      lifecycle.autoStart();
      slot.publishSettings(
          new PayloadSecuritySettings(new EncryptionOptions(true, null), Set.of(), null, null));
      slot.publishStarted();
      var failure =
          assertThrows(
              EncryptionConfigurationException.class,
              () -> scheduler.deliverSignal("approval", "payload"));
      assertSame(failure, assertThrows(EncryptionConfigurationException.class, job()::submit));
      assertSame(failure, assertThrows(EncryptionConfigurationException.class, lifecycle::start));
      verifyNoInteractions(signals, serializer, store, runtime, proxy);
    } finally {
      slot.release(null);
      EngineRegistry.release(slot);
    }
  }

  @Test
  void readyEventPreparesThenStartsInOrder() {
    when(readiness.isReady()).thenReturn(true);
    var trigger = new RatchetAutoStart(lifecycle);
    trigger.onStartup(new Object());
    trigger.start();
    assertEquals(State.STARTED, lifecycle.state());
    var order =
        inOrder(
            recurring,
            encryption,
            producer,
            masking,
            bindings,
            readiness,
            configureTimeout,
            runtime,
            installation);
    order.verify(recurring).validateDeclarations();
    order.verify(encryption).install();
    order.verify(producer).registerPayloadSerializer();
    order.verify(masking).install();
    order.verify(masking).beanClass();
    order.verify(encryption).settings(null);
    order.verify(bindings).logBindings();
    order.verify(readiness).isReady();
    order.verify(configureTimeout).run();
    order.verify(installation).bindRuntime(any(), eq(executor));
    order.verify(runtime).start();
    order.verify(recurring).startRegistration();
    verifyNoMoreInteractions(
        recurring,
        encryption,
        producer,
        masking,
        bindings,
        readiness,
        configureTimeout,
        runtime,
        installation);
    assertFalse(lifecycle.watchdogArmed());
  }

  @Test
  void webStopCallsLifecycleShutdown() {
    var application = mock(DefaultRatchetLifecycle.class);
    new RatchetAutoStart(application).stop();
    verify(application).onShutdown();
  }

  @Test
  void explicitStartBeforeTheEventNeedsNoReadinessCheck() {
    lifecycle.start();
    lifecycle.autoStart();
    verifyNoInteractions(readiness);
    verify(recurring).validateDeclarations();
    verify(runtime).start();
    verify(recurring).startRegistration();
  }

  @Test
  void unavailableEventOnlyPreparesAndExplicitStartCancelsWatchdog() {
    lifecycle.autoStart();
    lifecycle.autoStart();
    assertEquals(State.WAITING, lifecycle.state());
    assertTrue(lifecycle.watchdogArmed());
    verifyNoInteractions(runtime, executor, installation, store);
    lifecycle.start();
    assertFalse(lifecycle.watchdogArmed());
    assertEquals(State.STARTED, lifecycle.state());
    verify(readiness).isReady();
    verifyNoMoreInteractions(readiness);
    verify(recurring).validateDeclarations();
    verify(encryption).install();
    verify(producer).registerPayloadSerializer();
    verify(masking).install();
    verify(bindings).logBindings();
    verify(runtime).start();
    verify(recurring).startRegistration();
  }

  @Test
  void watchdogOnlyReportsOnceAndNeverStartsTheRuntime() {
    lifecycle.autoStart();
    assertTrue(errors.isEmpty());
    watchdog.fire();
    assertTrue(watchdog.cancelled);
    assertEquals(1, errors.size());
    assertFalse(lifecycle.watchdogArmed());
    assertTrue(errors.get(0).getMessage().contains("RatchetLifecycle.start()"));
    assertTrue(errors.get(0).getMessage().contains("GlassFish 8"));
    lifecycle.autoStart();
    watchdog.fire();
    assertEquals(1, errors.size());
    assertEquals(State.WAITING, lifecycle.state());
    verifyNoInteractions(runtime, installation);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void leavingWaitingPreventsTheAlarm(boolean shutdown) {
    lifecycle.autoStart();
    if (shutdown) lifecycle.onShutdown();
    else lifecycle.start();
    assertFalse(lifecycle.watchdogArmed());
    assertTrue(watchdog.cancelled);
    watchdog.fire();
    assertTrue(errors.isEmpty());
    if (shutdown) verifyNoInteractions(runtime, installation);
  }

  @Test
  void shutdownBeforeEitherPhaseNeverTouchesRuntime() {
    lifecycle.onShutdown();
    assertEquals(State.STOPPED, lifecycle.state());
    assertThrows(IllegalStateException.class, lifecycle::start);
    assertThrows(IllegalStateException.class, lifecycle.startGate(proxy)::requireStarted);
    verifyNoInteractions(runtime, recurring, installation, readiness);
  }

  @Test
  void shutdownWhilePreparedCannotStartOrArmTheWatchdog() {
    when(readiness.isReady())
        .thenAnswer(
            call -> {
              assertEquals(State.PREPARED, lifecycle.state());
              lifecycle.onShutdown();
              return true;
            });
    lifecycle.autoStart();
    assertFalse(lifecycle.watchdogArmed());
    assertEquals(State.STOPPED, lifecycle.state());
    verifyNoInteractions(runtime, installation);
  }

  @Test
  void failedPreparationIsTerminalAndSkipsRuntimeTeardown() {
    var failure = new IllegalArgumentException("bad declarations");
    doThrow(failure).when(recurring).validateDeclarations();
    assertSame(failure, assertThrows(IllegalArgumentException.class, lifecycle::autoStart));
    assertSame(failure, assertThrows(IllegalArgumentException.class, lifecycle::start));
    lifecycle.onShutdown();
    verifyNoInteractions(encryption, readiness, runtime, installation);
    assertEquals(1, errors.size());
  }

  @Test
  void failedStartIsLoggedOnceAndRethrownToEveryCallerAndSubmit() {
    var failure = new IllegalArgumentException("schema");
    when(readiness.isReady()).thenReturn(true);
    doThrow(failure).when(runtime).start();
    assertSame(failure, assertThrows(IllegalArgumentException.class, lifecycle::autoStart));
    assertEquals(State.FAILED, lifecycle.state());
    assertSame(failure, assertThrows(IllegalArgumentException.class, lifecycle::start));
    assertSame(
        failure,
        assertThrows(IllegalArgumentException.class, lifecycle.startGate(proxy)::requireStarted));
    verifyNoInteractions(proxy);
    verify(runtime).start();
    verify(recurring).validateDeclarations();
    verifyNoMoreInteractions(recurring);
    assertEquals(1, errors.size());
    assertSame(failure, errors.get(0).getThrown());
    lifecycle.onShutdown();
    verify(runtime).onShutdown();
  }

  @Test
  void registrationFailureDoesNotUndoAStartedRuntime() {
    doThrow(new IllegalStateException("executor unavailable")).when(recurring).startRegistration();
    lifecycle.start();
    lifecycle.startGate(proxy).requireStarted();
    assertEquals(State.STARTED, lifecycle.state());
    verifyNoInteractions(readiness, proxy);
    assertEquals(1, errors.size());
    assertTrue(errors.get(0).getMessage().contains("registration"));
  }

  @Test
  void nonRuntimeFailureIsWrappedWithItsCause() {
    var failure = new AssertionError("hook");
    doThrow(failure).when(runtime).start();
    assertSame(failure, assertThrows(IllegalStateException.class, lifecycle::start).getCause());
    assertSame(failure, assertThrows(IllegalStateException.class, lifecycle::start).getCause());
    verify(runtime).start();
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void concurrentCallerWaitsForTheSameOutcome(boolean fail) throws Exception {
    var entered = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    var failure = new IllegalArgumentException("start failed");
    when(readiness.isReady()).thenReturn(true);
    doAnswer(
            call -> {
              entered.countDown();
              assertTrue(release.await(5, SECONDS));
              if (fail) throw failure;
              return null;
            })
        .when(runtime)
        .start();
    var pool = Executors.newFixedThreadPool(2);
    try {
      var first = pool.submit(lifecycle::autoStart);
      assertTrue(entered.await(5, SECONDS));
      var secondEntered = new CountDownLatch(1);
      var second =
          pool.submit(
              () -> {
                secondEntered.countDown();
                lifecycle.start();
              });
      assertTrue(secondEntered.await(5, SECONDS));
      assertThrows(TimeoutException.class, () -> second.get(100, MILLISECONDS));
      release.countDown();
      for (var result : List.of(first, second)) {
        if (fail)
          assertSame(
              failure,
              assertThrows(ExecutionException.class, () -> result.get(5, SECONDS)).getCause());
        else result.get(5, SECONDS);
      }
      verify(recurring).validateDeclarations();
      verify(runtime).start();
      assertEquals(fail ? 1 : 0, errors.size());
    } finally {
      release.countDown();
      pool.shutdownNow();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void timeoutNamesTheThreadRunningEitherPhaseAndDoesNotPoisonItsStart(boolean preparing)
      throws Exception {
    configure(Duration.ofMillis(100));
    var entered = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    var block =
        doAnswer(
            call -> {
              entered.countDown();
              assertTrue(release.await(5, SECONDS));
              return null;
            });
    if (preparing) block.when(recurring).validateDeclarations();
    else block.when(runtime).start();
    var pool = Executors.newSingleThreadExecutor(task -> new Thread(task, "deployment-1"));
    try {
      var first = pool.submit(lifecycle::start);
      assertTrue(entered.await(5, SECONDS));
      assertTrue(
          assertThrows(IllegalStateException.class, lifecycle::start)
              .getMessage()
              .contains("deployment-1"));
      release.countDown();
      first.get(5, SECONDS);
      assertEquals(State.STARTED, lifecycle.state());
      assertTrue(errors.isEmpty());
    } finally {
      release.countDown();
      pool.shutdownNow();
    }
  }

  @Test
  void beforeStartCannotReenterOrSubmit() {
    var gate = lifecycle.startGate(proxy);
    doAnswer(
            call -> {
              assertTrue(
                  assertThrows(IllegalStateException.class, lifecycle::start)
                      .getMessage()
                      .contains("recursively"));
              assertTrue(
                  assertThrows(IllegalStateException.class, gate::requireStarted)
                      .getMessage()
                      .contains("submit"));
              return null;
            })
        .when(runtime)
        .start();
    lifecycle.start();
    verifyNoInteractions(readiness, proxy);
  }

  @Test
  void inlineRegistrationCanSubmitWhileTheCoordinatorIsStillStarting() {
    var gate = lifecycle.startGate(proxy);
    doAnswer(
            call -> {
              assertEquals(State.STARTING, lifecycle.state());
              gate.requireStarted();
              return null;
            })
        .when(recurring)
        .startRegistration();
    lifecycle.start();
    gate.requireStarted();
    verifyNoInteractions(readiness, proxy);
  }

  private InvocationJobBuilder job() {
    return job(submissions(null, null));
  }

  private InvocationJobBuilder job(DefaultInvocationSubmissionService submissions) {
    var invocation =
        new JobInvocation(
            DefaultRatchetLifecycleTest.class.getName(), "run", "()V", true, List.of(), null);
    return submissions.enqueueInvocation(invocation);
  }

  private DefaultInvocationSubmissionService submissions(
      RecurringJobStore schedules, CallerPrincipalProvider caller) {
    var resolver = new DefaultJobInvocationResolver();
    var service =
        new DefaultJobCreationService(
            null,
            store,
            store,
            null,
            store,
            null,
            schedules,
            mock(JobWakeupService.class),
            mock(RecurringScheduler.class),
            resolver,
            new JobPayloadInputValidator(),
            caller,
            null,
            null,
            name -> true,
            null,
            null,
            Clock.systemUTC(),
            false,
            null,
            null,
            mock(AfterCommitRegistrar.class),
            new DefaultErrorSanitizer());
    service.configureStartGate(lifecycle.startGate(proxy));
    return new DefaultInvocationSubmissionService(service, resolver);
  }

  private void acceptJobs() {
    when(store.create(any()))
        .thenAnswer(
            call -> {
              JobEntity entity = call.getArgument(0);
              entity.setId(UUID.randomUUID());
              return entity;
            });
  }

  static class ScheduledBean {
    @Recurring(id = "startup-job", cron = "0 0/5 * * * ?")
    public void run() {}
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void firstSubmissionKeepsItsCallerOffHooksAndRecurringMasters(boolean retry) throws Exception {
    var hook = mock(SchedulerLifecycleHook.class);
    lifecycle = DefaultRatchetLifecycleHookTest.withHooks(hook);
    lifecycle.readiness = readiness;
    lifecycle.encryption = encryption;
    lifecycle.producer = producer;
    lifecycle.masking = masking;
    lifecycle.bindings = bindings;
    var schedules = mock(RecurringJobStore.class);
    var caller = CallerPrincipalProvider.fromSupplier(() -> Optional.of("request-user"));
    var submissions = submissions(schedules, caller);
    lifecycle.recurring =
        new RecurringJobProcessor(
            submissions,
            store,
            null,
            mock(RecurringMethodInvoker.class),
            null,
            null,
            RatchetOptions.defaults(),
            Set.of(ScheduledBean.class),
            Clock.systemUTC(),
            null,
            type -> type);
    var scheduler = mock(ScheduledExecutorService.class);
    if (retry) {
      var provider = mock(ExecutorProvider.class);
      when(provider.getScheduledExecutor()).thenReturn(scheduler);
      var field = RecurringJobProcessor.class.getDeclaredField("executorProvider");
      field.setAccessible(true);
      field.set(lifecycle.recurring, provider);
      when(schedules.createRecurring(any(), any()))
          .thenThrow(new IllegalStateException("store unavailable"))
          .thenReturn(UUID.randomUUID());
    }
    doAnswer(call -> job(submissions).submit()).when(hook).afterStart();
    when(readiness.isReadyForSubmission()).thenReturn(true);
    forwardStartThroughProxy();
    acceptJobs();

    job(submissions).submit();

    var jobs = ArgumentCaptor.forClass(JobEntity.class);
    verify(store, times(2)).create(jobs.capture());
    assertNull(jobs.getAllValues().get(0).getCallerPrincipal());
    assertEquals("request-user", jobs.getAllValues().get(1).getCallerPrincipal());
    if (retry) {
      var attempt = ArgumentCaptor.forClass(Runnable.class);
      verify(scheduler).schedule(attempt.capture(), eq(500L), eq(MILLISECONDS));
      var pool = Executors.newSingleThreadExecutor();
      try {
        pool.submit(
                () -> {
                  assertEquals(
                      Optional.of("request-user"), CallerPrincipalResolution.resolve(null, caller));
                  attempt.getValue().run();
                  assertEquals(
                      Optional.of("request-user"), CallerPrincipalResolution.resolve(null, caller));
                })
            .get(5, SECONDS);
      } finally {
        pool.shutdownNow();
      }
    }
    var masters = ArgumentCaptor.forClass(RecurringJobDefinition.class);
    verify(schedules, times(retry ? 2 : 1)).createRecurring(masters.capture(), any());
    for (var master : masters.getAllValues()) {
      assertEquals("startup-job", master.businessKey());
      assertNull(master.callerPrincipal());
    }
  }

  @Test
  void earlySubmissionStartsThroughTheProxyBeforeTheFirstStoreCall() {
    var job = job();
    when(readiness.isReadyForSubmission()).thenReturn(false, true);
    forwardStartThroughProxy();
    acceptJobs();
    lifecycle.autoStart();
    var error = assertThrows(IllegalStateException.class, job::submit);
    assertTrue(error.getMessage().contains("RatchetLifecycle.start()"));
    assertEquals(State.WAITING, lifecycle.state());
    verifyNoInteractions(store, runtime, proxy);
    job.submit();
    var order = inOrder(readiness, proxy, runtime, store);
    order.verify(readiness, times(2)).isReadyForSubmission();
    order.verify(proxy).start();
    order.verify(runtime).start();
    order.verify(store).findOriginalJobIdByIdempotencyKey(any());
    order.verify(store).create(any());
    assertEquals(State.STARTED, lifecycle.state());
  }

  private DefaultJobSchedulerService scheduler(SignalStore signals, PayloadSerializer serializer) {
    var scheduler =
        new DefaultJobSchedulerService(
            null,
            store,
            store,
            store,
            store,
            store,
            null,
            null,
            store,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            signals,
            serializer,
            null,
            Clock.systemUTC(),
            null,
            null,
            null,
            null,
            null);
    scheduler.configureStartGate(lifecycle.startGate(proxy));
    return scheduler;
  }

  @Test
  void earlySignalDeliveryStartsThroughTheProxyBeforeTheFirstStoreCall() {
    var signals = mock(SignalStore.class);
    var serializer = mock(PayloadSerializer.class);
    var scheduler = scheduler(signals, serializer);
    when(readiness.isReadyForSubmission()).thenReturn(true);
    forwardStartThroughProxy();
    doAnswer(
            call -> {
              EncryptionTestKit.install(false);
              return null;
            })
        .when(encryption)
        .install();
    when(serializer.serialize(eq("payload"), anyLong())).thenReturn("serialized");

    try {
      scheduler.deliverSignal("approval", "payload");

      var order = inOrder(readiness, proxy, encryption, runtime, serializer, signals);
      order.verify(readiness).isReadyForSubmission();
      order.verify(proxy).start();
      order.verify(encryption).install();
      order.verify(runtime).start();
      order.verify(serializer).serialize(eq("payload"), anyLong());
      order
          .verify(signals)
          .deliverSignalByKey(
              eq("approval"),
              argThat(EncryptionEnvelope::isFramed),
              eq("RAW"),
              eq("APPROVED"),
              isNull(),
              anyString(),
              any(),
              anyString());
      verifyNoMoreInteractions(store, signals);
      assertEquals(State.STARTED, lifecycle.state());
    } finally {
      EncryptionHolder.disable();
    }
  }

  @Test
  void repeatedShutdownStopsTheRuntimeOnce() {
    lifecycle.start();
    lifecycle.onShutdown();
    lifecycle.onShutdown();
    verify(runtime).onShutdown();
  }

  private void blockRuntimeShutdown(CountDownLatch entered, CountDownLatch finish) {
    doAnswer(
            call -> {
              entered.countDown();
              assertTrue(finish.await(10, SECONDS));
              return null;
            })
        .when(runtime)
        .onShutdown();
  }

  @Test
  void concurrentShutdownWaitsForTheRuntimeToStop() throws Exception {
    lifecycle.start();
    var slot = EngineRegistry.claim(app).slot();
    var entered = new CountDownLatch(1);
    var finish = new CountDownLatch(1);
    blockRuntimeShutdown(entered, finish);
    var waiting = new AtomicReference<Thread>();
    var pool = Executors.newFixedThreadPool(2);
    try {
      var first = pool.submit(lifecycle::onShutdown);
      assertTrue(entered.await(5, SECONDS));
      var second =
          pool.submit(
              () -> {
                waiting.set(Thread.currentThread());
                lifecycle.onShutdown();
                return slot.status();
              });
      await()
          .atMost(5, SECONDS)
          .until(
              () ->
                  second.isDone()
                      || (waiting.get() != null
                          && waiting.get().getState() == Thread.State.TIMED_WAITING));
      assertFalse(second.isDone(), "The second shutdown returned during the drain");
      assertEquals(Status.STOPPING, slot.status());
      finish.countDown();
      first.get(5, SECONDS);
      assertEquals(Status.RELEASED, second.get(5, SECONDS));
      assertTrue(warnings.isEmpty());
      verify(runtime).onShutdown();
    } finally {
      finish.countDown();
      pool.shutdownNow();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void interruptedOrTimedOutShutdownWaitLogsAndReturns(boolean interrupt) throws Exception {
    if (!interrupt) configure(Duration.ofMillis(100));
    lifecycle.start();
    var entered = new CountDownLatch(1);
    var finish = new CountDownLatch(1);
    blockRuntimeShutdown(entered, finish);
    var pool = Executors.newFixedThreadPool(2);
    try {
      var first = pool.submit(lifecycle::onShutdown);
      assertTrue(entered.await(5, SECONDS));
      var second =
          pool.submit(
              () -> {
                if (interrupt) Thread.currentThread().interrupt();
                lifecycle.onShutdown();
                return Thread.currentThread().isInterrupted();
              });
      assertEquals(interrupt, second.get(2, SECONDS));
      assertEquals(1, warnings.size());
      assertTrue(warnings.get(0).getMessage().contains(interrupt ? "Interrupted" : "Timed out"));
      assertFalse(first.isDone());
      finish.countDown();
      first.get(5, SECONDS);
      verify(runtime).onShutdown();
    } finally {
      finish.countDown();
      pool.shutdownNow();
    }
  }

  @Test
  void recursiveShutdownDoesNotWaitForItself() throws Exception {
    lifecycle.start();
    doAnswer(
            call -> {
              lifecycle.onShutdown();
              return null;
            })
        .when(runtime)
        .onShutdown();
    var pool = Executors.newSingleThreadExecutor();
    try {
      pool.submit(lifecycle::onShutdown).get(2, SECONDS);
      assertTrue(warnings.isEmpty());
      verify(runtime).onShutdown();
    } finally {
      pool.shutdownNow();
    }
  }

  @Test
  void drainingAllowsFollowUpJobsAndSignalsButCannotRestartTheEngine() throws Exception {
    lifecycle.start();
    acceptJobs();
    var signals = mock(SignalStore.class);
    var serializer = mock(PayloadSerializer.class);
    var scheduler = scheduler(signals, serializer);
    when(serializer.serialize(eq("payload"), anyLong())).thenReturn("serialized");
    var entered = new CountDownLatch(1);
    var finish = new CountDownLatch(1);
    blockRuntimeShutdown(entered, finish);
    var pool = Executors.newSingleThreadExecutor();
    try {
      var shutdown = pool.submit(lifecycle::onShutdown);
      assertTrue(entered.await(5, SECONDS));
      assertEquals(
          "Ratchet has stopped",
          assertThrows(IllegalStateException.class, lifecycle::start).getMessage());
      job().submit();
      scheduler.deliverSignal("approval", "payload");
      verify(store).create(any());
      verify(signals)
          .deliverSignalByKey(
              eq("approval"),
              eq("serialized"),
              eq("RAW"),
              eq("APPROVED"),
              isNull(),
              anyString(),
              any(),
              anyString());

      finish.countDown();
      shutdown.get(5, SECONDS);
      assertEquals(
          "Ratchet has stopped",
          assertThrows(IllegalStateException.class, job()::submit).getMessage());
      assertThrows(
          IllegalStateException.class, () -> scheduler.deliverSignal("approval", "payload"));
      verifyNoInteractions(proxy, readiness);
    } finally {
      finish.countDown();
      pool.shutdownNow();
    }
  }

  @Test
  void failedEngineRejectsSubmissionsWhileItShutsDown() throws Exception {
    doThrow(new IllegalStateException("engine failed")).when(runtime).start();
    assertThrows(IllegalStateException.class, lifecycle::start);
    acceptJobs();
    var entered = new CountDownLatch(1);
    var finish = new CountDownLatch(1);
    blockRuntimeShutdown(entered, finish);
    var pool = Executors.newSingleThreadExecutor();
    try {
      var shutdown = pool.submit(lifecycle::onShutdown);
      assertTrue(entered.await(5, SECONDS));
      assertThrows(IllegalStateException.class, job()::submit);
      verifyNoInteractions(store);
      finish.countDown();
      shutdown.get(5, SECONDS);
    } finally {
      finish.countDown();
      pool.shutdownNow();
    }
  }

  @Test
  void onlyAfterStartCanSubmitAndDeliverASignal() {
    var submitter = mock(SchedulerLifecycleHook.class);
    var sender = mock(SchedulerLifecycleHook.class);
    lifecycle = DefaultRatchetLifecycleHookTest.withHooks(submitter, sender);
    var signals = mock(SignalStore.class);
    var serializer = mock(PayloadSerializer.class);
    var scheduler = scheduler(signals, serializer);
    when(serializer.serialize(eq("payload"), anyLong())).thenReturn("serialized");
    acceptJobs();
    var rejected = new AtomicReference<IllegalStateException>();
    doAnswer(
            call -> {
              rejected.set(assertThrows(IllegalStateException.class, job()::submit));
              return null;
            })
        .when(submitter)
        .beforeStart();
    doAnswer(call -> job().submit()).when(submitter).afterStart();
    doAnswer(call -> scheduler.deliverSignal("approval", "payload")).when(sender).afterStart();

    lifecycle.start();

    assertNotNull(rejected.get());
    assertTrue(rejected.get().getMessage().contains("before the engine is ready"));
    verify(store).create(any());
    verify(signals)
        .deliverSignalByKey(
            eq("approval"),
            eq("serialized"),
            eq("RAW"),
            eq("APPROVED"),
            isNull(),
            anyString(),
            any(),
            anyString());
    verifyNoInteractions(proxy);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void anotherThreadsSubmissionWaitsForHooksAndRegistration(boolean duringHook) throws Exception {
    var hook = mock(SchedulerLifecycleHook.class);
    if (duringHook) lifecycle = DefaultRatchetLifecycleHookTest.withHooks(hook);
    var entered = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    var block =
        doAnswer(
            call -> {
              entered.countDown();
              assertTrue(release.await(10, SECONDS));
              return null;
            });
    if (duringHook) block.when(hook).afterStart();
    else block.when(recurring).startRegistration();
    acceptJobs();
    var job = job();
    var submitting = new AtomicReference<Thread>();
    var pool = Executors.newFixedThreadPool(2);
    try {
      var starting = pool.submit(lifecycle::start);
      assertTrue(entered.await(5, SECONDS));
      var result =
          pool.submit(
              () -> {
                submitting.set(Thread.currentThread());
                job.submit();
                return lifecycle.state();
              });
      await()
          .atMost(5, SECONDS)
          .until(
              () ->
                  result.isDone()
                      || (submitting.get() != null
                          && submitting.get().getState() == Thread.State.TIMED_WAITING));
      assertFalse(result.isDone());
      verifyNoInteractions(store);
      release.countDown();
      starting.get(5, SECONDS);
      assertEquals(State.STARTED, result.get(5, SECONDS));
      verify(store).create(any());
    } finally {
      release.countDown();
      pool.shutdownNow();
    }
  }

  private void forwardStartThroughProxy() {
    doAnswer(
            call -> {
              lifecycle.start();
              return null;
            })
        .when(proxy)
        .start();
  }

  public static void run() {}
}
