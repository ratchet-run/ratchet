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

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.time.Duration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.spi.NodeIdentityProvider;
import run.ratchet.store.spi.LockStore;

@ExtendWith(MockitoExtension.class)
class StoreBackedStartupCoordinatorTest {

  @Mock private LockStore lockStore;
  @Mock private NodeIdentityProvider nodeIdentityProvider;

  private StoreBackedStartupCoordinator coordinator;

  @BeforeEach
  void setUp() {
    coordinator = new StoreBackedStartupCoordinator(lockStore, nodeIdentityProvider);
  }

  @Test
  void tryAcquire_usesStoreBackedLeaseWithStartupPrefix() {
    when(nodeIdentityProvider.getNodeId()).thenReturn("node-1");
    when(lockStore.tryLock(
            "startup:recurring-annotation-orphan-cleanup", Duration.ofMinutes(5), "node-1"))
        .thenReturn(true);

    assertTrue(
        coordinator.tryAcquire("recurring-annotation-orphan-cleanup", Duration.ofMinutes(5)));

    verify(lockStore)
        .tryLock("startup:recurring-annotation-orphan-cleanup", Duration.ofMinutes(5), "node-1");
  }

  @Test
  void usesTheNormalizedCustomNodeIdWhenAcquiringAndReleasing() {
    String accepted = "n".repeat(64);
    when(nodeIdentityProvider.getNodeId()).thenReturn(" " + accepted + " ");
    var ttl = Duration.ofMinutes(5);
    when(lockStore.tryLock("startup:cleanup", ttl, accepted)).thenReturn(true);

    assertTrue(coordinator.tryAcquire("cleanup", ttl));
    coordinator.release("cleanup");
    verify(lockStore).unlock("startup:cleanup", accepted);
  }

  @Test
  void tryAcquire_returnsFalseWhenStoreLeaseIsUnavailable() {
    when(nodeIdentityProvider.getNodeId()).thenReturn("node-1");
    when(lockStore.tryLock(
            "startup:recurring-annotation-orphan-cleanup", Duration.ofMinutes(5), "node-1"))
        .thenReturn(false);

    assertFalse(
        coordinator.tryAcquire("recurring-annotation-orphan-cleanup", Duration.ofMinutes(5)));
  }

  @Test
  void tryAcquire_propagatesTransientStoreFailure() {
    when(nodeIdentityProvider.getNodeId()).thenReturn("node-1");
    var failure = new RatchetTransientStoreException("deadlock");
    when(lockStore.tryLock("startup:cleanup", Duration.ofMinutes(5), "node-1")).thenThrow(failure);
    assertSame(
        failure,
        assertThrows(
            RatchetTransientStoreException.class,
            () -> coordinator.tryAcquire("cleanup", Duration.ofMinutes(5))));
  }

  @Test
  void release_usesStoreBackedLeaseWithStartupPrefix() {
    when(nodeIdentityProvider.getNodeId()).thenReturn("node-1");

    coordinator.release("recurring-annotation-orphan-cleanup");

    verify(lockStore).unlock("startup:recurring-annotation-orphan-cleanup", "node-1");
  }

  @Test
  void countsPrefixAndInteriorWhitespaceWhenAcquiringButCanReleaseOlderNames() {
    var ttl = Duration.ofMinutes(5);
    String action = "😀".repeat(60);
    String longName = "\u3000" + action;
    assertThrows(IllegalArgumentException.class, () -> coordinator.tryAcquire(longName, ttl));
    verifyNoInteractions(lockStore, nodeIdentityProvider);
    when(nodeIdentityProvider.getNodeId()).thenReturn("owner");
    String padded = action + "\u3000";
    when(lockStore.tryLock("startup:" + action, ttl, "owner")).thenReturn(true);
    assertTrue(coordinator.tryAcquire(" " + padded + " ", ttl));
    coordinator.release(longName);
    verify(lockStore).unlock("startup:" + longName, "owner");
  }

  @Test
  void newActionRejectsControlsButReleaseUsesOriginalPrefixedName() {
    String raw = " \u3000old\taction ";
    var ttl = Duration.ofMinutes(5);
    assertThrows(IllegalArgumentException.class, () -> coordinator.tryAcquire(raw, ttl));
    verifyNoInteractions(lockStore, nodeIdentityProvider);
    when(nodeIdentityProvider.getNodeId()).thenReturn("old-owner");
    coordinator.release(raw);
    verify(lockStore).unlock("startup:\u3000old\taction", "old-owner");
  }

  @Test
  void startupAcquireAndReleaseUseTheSameNameWithLeadingUnicodePadding() {
    var ttl = Duration.ofMinutes(5);
    when(nodeIdentityProvider.getNodeId()).thenReturn("owner");
    when(lockStore.tryLock("startup:\u3000action", ttl, "owner")).thenReturn(true);
    assertTrue(coordinator.tryAcquire(" \u3000action\u3000 ", ttl));
    coordinator.release(" \u3000action\u3000 ");
    verify(lockStore).unlock("startup:\u3000action", "owner");
  }

  @Test
  void tryAcquire_rejectsBlankActionName() {
    assertThrows(
        IllegalArgumentException.class, () -> coordinator.tryAcquire("   ", Duration.ofMinutes(5)));
  }

  @Test
  void tryAcquire_rejectsNonPositiveLeaseTtl() {
    assertThrows(
        IllegalArgumentException.class,
        () -> coordinator.tryAcquire("recurring-annotation-orphan-cleanup", Duration.ZERO));
    assertThrows(
        IllegalArgumentException.class,
        () -> coordinator.tryAcquire("recurring-annotation-orphan-cleanup", Duration.ofNanos(-1)));
  }

  @Test
  void tryAcquire_rejectsNullLeaseTtl() {
    assertThrows(
        NullPointerException.class,
        () -> coordinator.tryAcquire("recurring-annotation-orphan-cleanup", null));
  }
}
