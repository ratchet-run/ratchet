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

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import run.ratchet.api.RatchetOptions.EncryptionOptions;
import run.ratchet.api.exception.EncryptionConfigurationException;
import run.ratchet.encryption.AesGcmPayloadEncryption;
import run.ratchet.encryption.SecretKeyProvider;
import run.ratchet.ri.cdi.EncryptionInstaller;
import run.ratchet.ri.cdi.PayloadMaskingPolicyInstaller;
import run.ratchet.ri.cdi.PayloadSecuritySettings;
import run.ratchet.ri.cdi.RatchetLifecycle;
import run.ratchet.ri.cdi.RatchetProducer;
import run.ratchet.ri.cdi.RecurringJobProcessor;
import run.ratchet.ri.cdi.SpiBindingLogger;
import run.ratchet.ri.cdi.internal.DefaultRatchetLifecycle.State;
import run.ratchet.ri.cdi.internal.EngineSlot.Status;
import run.ratchet.store.util.DefaultPayloadMaskingPolicy;

class EngineRegistryTest {
  private final String app = UUID.randomUUID().toString();
  private final RatchetLifecycle runtime = mock(RatchetLifecycle.class);
  private final DefaultRatchetLifecycle owner = module(runtime);
  private final RatchetLifecycle unusedRuntime = mock(RatchetLifecycle.class);
  private final DefaultRatchetLifecycle follower = module(unusedRuntime);

  private DefaultRatchetLifecycle module(RatchetLifecycle engine) {
    var lifecycle =
        new DefaultRatchetLifecycle(
            engine, () -> {}, Duration.ofSeconds(10), (task, delay) -> () -> {}) {
          @Override
          String applicationName() {
            return app;
          }
        };
    lifecycle.readiness = mock(StartupReadiness.class);
    return lifecycle;
  }

  @AfterEach
  void stop() {
    follower.onShutdown();
    owner.onShutdown();
    verifyNoInteractions(unusedRuntime, follower.readiness);
  }

  @Test
  void onlyNamesInCommonShareASlot() {
    var first = EngineRegistry.claim(app);
    var second = EngineRegistry.claim(app);
    var other = EngineRegistry.claim(app + "-other");
    var unnamed = EngineRegistry.claim(null);
    var alsoUnnamed = EngineRegistry.claim(null);
    try {
      assertTrue(first.owner());
      assertFalse(second.owner());
      assertSame(first.slot(), second.slot());
      assertTrue(other.owner());
      assertNotSame(first.slot(), other.slot());
      assertTrue(unnamed.owner());
      assertTrue(alsoUnnamed.owner());
      assertNotSame(unnamed.slot(), alsoUnnamed.slot());
      EngineRegistry.release(second.slot());
      assertSame(first.slot(), EngineRegistry.claim(app).slot());
    } finally {
      release(first.slot());
      release(other.slot());
    }
  }

  @Test
  void stoppingKeepsTheSlotAndLateReleaseCannotEvictItsReplacement() {
    var slot = EngineRegistry.claim(app).slot();
    slot.publishSettings(PayloadSecuritySettings.NONE);
    slot.publishStarted();
    slot.stopping();
    assertEquals(Status.STOPPING, slot.status());
    assertSame(slot, EngineRegistry.claim(app).slot());
    assertThrows(IllegalStateException.class, slot::isStarted);
    slot.release(null);
    var next = EngineRegistry.claim(app);
    try {
      assertTrue(next.owner());
      assertNotSame(slot, next.slot());
      EngineRegistry.release(slot);
      assertSame(next.slot(), EngineRegistry.claim(app).slot());
    } finally {
      release(next.slot());
    }
  }

  private static void release(EngineSlot slot) {
    slot.release(null);
    EngineRegistry.release(slot);
  }

  @Test
  void timeoutAndInterruptionLeaveTheSlotUsable() {
    var slot = new EngineSlot(app);
    var timeout = assertThrows(IllegalStateException.class, () -> slot.awaitStarted(Duration.ZERO));
    assertTrue(timeout.getMessage().contains("Timed out"));
    Thread.currentThread().interrupt();
    try {
      var interrupted =
          assertThrows(
              IllegalStateException.class, () -> slot.awaitStarted(Duration.ofSeconds(10)));
      assertTrue(interrupted.getCause() instanceof InterruptedException);
      assertTrue(Thread.currentThread().isInterrupted());
    } finally {
      Thread.interrupted();
    }
    assertThrows(IllegalStateException.class, slot::publishStarted);
    slot.publishSettings(PayloadSecuritySettings.NONE);
    slot.publishStarted();
    slot.awaitStarted(Duration.ZERO);
  }

  private void configure(DefaultRatchetLifecycle module, PayloadSecuritySettings settings) {
    module.recurring = mock(RecurringJobProcessor.class);
    module.encryption = mock(EncryptionInstaller.class);
    module.producer = mock(RatchetProducer.class);
    module.masking = mock(PayloadMaskingPolicyInstaller.class);
    module.bindings = mock(SpiBindingLogger.class);
    when(module.masking.beanClass()).thenAnswer(call -> settings.maskingPolicy());
    when(module.encryption.settings(settings.maskingPolicy())).thenReturn(settings);
  }

  @Test
  void ownerPublishesBeforeStartupAndIgnoresAConflictingFollower() {
    var settings =
        new PayloadSecuritySettings(
            new EncryptionOptions(true, "aes"),
            Set.of(AesGcmPayloadEncryption.class),
            SecretKeyProvider.class,
            null);
    configure(owner, settings);
    configure(follower, PayloadSecuritySettings.NONE);
    doAnswer(
            call -> {
              var slot = EngineRegistry.claim(app).slot();
              assertSame(settings, slot.settings());
              assertFalse(slot.isStarted());
              assertThrows(EncryptionConfigurationException.class, follower::autoStart);
              return null;
            })
        .when(owner.bindings)
        .logBindings();
    owner.start();
    owner.startGate(runtime).requireStarted();
    verify(owner.encryption).settings(null);
    verify(owner.masking).install();
    assertEquals(State.STARTED, owner.state());
    verify(runtime).start();
  }

  @Test
  void extraKeyProviderFailsDuringPreparationAndLeavesTheOwnerRunning() {
    configure(owner, PayloadSecuritySettings.NONE);
    configure(
        follower,
        new PayloadSecuritySettings(
            PayloadSecuritySettings.NONE.encryption(), Set.of(), SecretKeyProvider.class, null));
    owner.autoStart();
    assertEquals(State.WAITING, owner.state());
    var mismatch = assertThrows(EncryptionConfigurationException.class, follower::autoStart);
    assertTrue(
        mismatch
            .getMessage()
            .contains(
                "KeyProvider (owner: none, this module: " + SecretKeyProvider.class.getName()));
    assertSame(mismatch, assertThrows(EncryptionConfigurationException.class, follower::start));
    owner.start();
    owner.startGate(runtime).requireStarted();
    verify(follower.encryption, never()).install();
    verify(follower.masking, never()).install();
  }

  @Test
  void followerCannotEnableEncryptionWhenTheOwnerHasItDisabled() {
    configure(owner, PayloadSecuritySettings.NONE);
    configure(
        follower,
        new PayloadSecuritySettings(new EncryptionOptions(true, null), Set.of(), null, null));
    owner.start();
    var mismatch = assertThrows(EncryptionConfigurationException.class, follower::autoStart);
    assertTrue(
        mismatch.getMessage().contains("Encryption enabled (owner: false, this module: true)"));
    assertEquals(State.FAILED, follower.state());
  }

  @Test
  void maskingAloneFailsDuringPreparation() {
    configure(owner, PayloadSecuritySettings.NONE);
    configure(
        follower,
        new PayloadSecuritySettings(
            PayloadSecuritySettings.NONE.encryption(),
            Set.of(),
            null,
            DefaultPayloadMaskingPolicy.class));
    owner.start();
    var mismatch = assertThrows(IllegalStateException.class, follower::autoStart);
    assertTrue(
        mismatch
            .getMessage()
            .contains(
                "PayloadMaskingPolicy (owner: none, this module: "
                    + DefaultPayloadMaskingPolicy.class.getName()));
    assertEquals(State.FAILED, follower.state());
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void earlyFollowerChecksAtFirstAdmissionAndKeepsTheFailure(boolean startFirst) {
    configure(owner, PayloadSecuritySettings.NONE);
    configure(
        follower,
        new PayloadSecuritySettings(
            new EncryptionOptions(true, null),
            Set.of(AesGcmPayloadEncryption.class),
            SecretKeyProvider.class,
            null));
    doAnswer(
            call -> {
              follower.autoStart();
              assertEquals(State.PREPARED, follower.state());
              return null;
            })
        .when(owner.masking)
        .install();
    owner.start();
    var gate = follower.startGate(unusedRuntime);
    var mismatch =
        startFirst
            ? assertThrows(EncryptionConfigurationException.class, follower::start)
            : assertThrows(EncryptionConfigurationException.class, gate::requireStarted);
    assertEquals(State.FAILED, follower.state());
    assertSame(mismatch, assertThrows(EncryptionConfigurationException.class, follower::start));
    assertSame(
        mismatch, assertThrows(EncryptionConfigurationException.class, gate::requireStarted));
    verify(follower.encryption).settings(null);
    owner.startGate(runtime).requireStarted();
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void followerWaitsForTheOwnersOutcomeWithoutBlockingSubmissions(boolean fail) throws Exception {
    owner.autoStart();
    follower.autoStart();
    var failure = new IllegalArgumentException("schema");
    if (fail) doThrow(failure).when(runtime).start();
    var gate = follower.startGate(unusedRuntime);
    var waiting = new AtomicReference<Thread>();
    var pool = Executors.newSingleThreadExecutor();
    try {
      var result =
          pool.submit(
              () -> {
                waiting.set(Thread.currentThread());
                follower.start();
              });
      await()
          .atMost(5, SECONDS)
          .until(
              () ->
                  waiting.get() != null && waiting.get().getState() == Thread.State.TIMED_WAITING);
      assertFalse(result.isDone());
      assertTrue(
          assertThrows(IllegalStateException.class, gate::requireStarted)
              .getMessage()
              .contains("Ratchet has not started yet"));
      verifyNoInteractions(runtime);

      if (fail) {
        assertSame(failure, assertThrows(IllegalArgumentException.class, owner::start));
        assertSame(
            failure,
            assertThrows(ExecutionException.class, () -> result.get(5, SECONDS)).getCause());
        assertSame(failure, assertThrows(IllegalArgumentException.class, follower::start));
        assertSame(failure, assertThrows(IllegalArgumentException.class, gate::requireStarted));
        assertReleased();
      } else {
        owner.start();
        result.get(5, SECONDS);
        gate.requireStarted();
        follower.start();
        owner.onShutdown();
        assertEquals(
            "Ratchet has stopped",
            assertThrows(IllegalStateException.class, follower::start).getMessage());
        assertEquals(
            "Ratchet has stopped",
            assertThrows(IllegalStateException.class, gate::requireStarted).getMessage());
        assertReleased();
      }
    } finally {
      pool.shutdownNow();
    }
  }

  @Test
  void failedPreparationPublishesTheCauseAndReleasesTheSlot() {
    owner.recurring = mock(RecurringJobProcessor.class);
    var failure = new IllegalArgumentException("bad declarations");
    doAnswer(
            call -> {
              follower.autoStart();
              throw failure;
            })
        .when(owner.recurring)
        .validateDeclarations();
    assertSame(failure, assertThrows(IllegalArgumentException.class, owner::autoStart));
    owner.onShutdown();
    assertSame(failure, assertThrows(IllegalArgumentException.class, follower::start));
    assertReleased();
    verifyNoInteractions(runtime);
  }

  @Test
  void shutdownDuringPreparationReleasesTheSlot() {
    when(owner.readiness.isReady())
        .thenAnswer(
            call -> {
              follower.autoStart();
              owner.onShutdown();
              return true;
            });
    owner.autoStart();
    assertEquals(
        "Ratchet has stopped",
        assertThrows(IllegalStateException.class, follower::start).getMessage());
    assertReleased();
    verifyNoInteractions(runtime);
  }

  @Test
  void shutdownWhileWaitingWakesTheFollower() throws Exception {
    owner.autoStart();
    var waiting = new AtomicReference<Thread>();
    var pool = Executors.newSingleThreadExecutor();
    try {
      var result =
          pool.submit(
              () -> {
                waiting.set(Thread.currentThread());
                follower.start();
              });
      await()
          .atMost(5, SECONDS)
          .until(
              () ->
                  waiting.get() != null && waiting.get().getState() == Thread.State.TIMED_WAITING);
      owner.onShutdown();
      assertEquals(
          "Ratchet has stopped",
          assertThrows(ExecutionException.class, () -> result.get(5, SECONDS))
              .getCause()
              .getMessage());
      assertReleased();
      verifyNoInteractions(runtime);
    } finally {
      pool.shutdownNow();
    }
  }

  @Test
  void concurrentClaimCompletesDuringTeardownAndFailedTeardownReleasesTheSlot() throws Exception {
    owner.start();
    var slot = EngineRegistry.claim(app).slot();
    assertTrue(slot.isStarted());
    var entered = new CountDownLatch(1);
    var finish = new CountDownLatch(1);
    var failure = new IllegalStateException("teardown");
    doAnswer(
            call -> {
              entered.countDown();
              assertTrue(finish.await(10, SECONDS));
              throw failure;
            })
        .when(runtime)
        .onShutdown();
    var pool = Executors.newFixedThreadPool(2);
    try {
      var shutdown = pool.submit(owner::onShutdown);
      assertTrue(entered.await(5, SECONDS));
      assertEquals(Status.STOPPING, slot.status());
      var claim = pool.submit(() -> EngineRegistry.claim(app)).get(5, SECONDS);
      assertFalse(claim.owner());
      assertSame(slot, claim.slot());
      assertEquals(
          "Ratchet has stopped",
          assertThrows(IllegalStateException.class, follower::start).getMessage());
      finish.countDown();
      assertSame(
          failure,
          assertThrows(ExecutionException.class, () -> shutdown.get(5, SECONDS)).getCause());
      assertEquals(Status.RELEASED, slot.status());
      assertReleased();
      verify(runtime).onShutdown();
    } finally {
      finish.countDown();
      pool.shutdownNow();
    }
  }

  private void assertReleased() {
    var next = EngineRegistry.claim(app);
    try {
      assertTrue(next.owner());
    } finally {
      release(next.slot());
    }
  }
}
