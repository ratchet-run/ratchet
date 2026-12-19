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
package run.ratchet.ri.core.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.ri.core.SingletonLease;
import run.ratchet.spi.NodeIdentityProvider;
import run.ratchet.store.spi.LockStore;

@ExtendWith(MockitoExtension.class)
class SingletonLeaseServiceTest {

  @Mock private LockStore lockStore;
  @Mock private NodeIdentityProvider nodeIdentityProvider;

  private SingletonLeaseService service;

  @BeforeEach
  void setUp() {
    service = new SingletonLeaseService(lockStore, nodeIdentityProvider);
  }

  @Test
  void releasesOnlyWhenTheGuardConfirmsAnExactMatch() {
    var guardedStore = mock(LockStore.class);
    var guarded = new SingletonLeaseService(guardedStore, nodeIdentityProvider);
    var cutoff = Instant.EPOCH;
    when(nodeIdentityProvider.getNodeId()).thenReturn("local");
    when(guardedStore.releaseLeaseFromInactiveNode("orphanRecovery", "other", cutoff))
        .thenReturn(Optional.of(false));
    when(guardedStore.releaseLeaseFromInactiveNode("orphanRecovery", "other ", cutoff))
        .thenReturn(Optional.of(true));
    when(guardedStore.releaseLeaseFromInactiveNode("orphanRecovery", "invalid-result", cutoff))
        .thenReturn(null);

    assertFalse(service.releaseHeldByInactiveNode("orphanRecovery", "other", cutoff));
    assertFalse(guarded.releaseHeldByInactiveNode("orphanRecovery", "other", cutoff));
    assertTrue(guarded.releaseHeldByInactiveNode("orphanRecovery", "other ", cutoff));
    assertFalse(guarded.releaseHeldByInactiveNode("orphanRecovery", "local ", cutoff));
    assertFalse(guarded.releaseHeldByInactiveNode("orphanRecovery", null, cutoff));
    assertFalse(guarded.releaseHeldByInactiveNode("orphanRecovery", "invalid-result", cutoff));
    verify(guardedStore).releaseLeaseFromInactiveNode("orphanRecovery", "other ", cutoff);
  }

  @Test
  void tryAcquire_returnsLease_whenStoreLeaseAcquired() {
    when(nodeIdentityProvider.getNodeId()).thenReturn("node-1");
    when(lockStore.tryLock("jobArchiver", Duration.ofMinutes(5), "node-1")).thenReturn(true);

    Optional<SingletonLease> lease = service.tryAcquire(" jobArchiver ", Duration.ofMinutes(5));

    assertTrue(lease.isPresent());
    assertEquals("jobArchiver", lease.get().name());
    assertEquals("node-1", lease.get().ownerNode());
  }

  @Test
  void leaseUsesTheSameCanonicalNameForAcquisitionRenewalAndRelease() {
    var ttl = Duration.ofMinutes(5);
    String name = "Lease-A";
    when(nodeIdentityProvider.getNodeId()).thenReturn("\u3000Node-A\u3000");
    when(lockStore.tryLock(name, ttl, "Node-A")).thenReturn(true);
    when(lockStore.renewLock(name, ttl, "Node-A")).thenReturn(true);

    try (var lease = service.tryAcquire(" \u3000" + name + "\u3000 ", ttl).orElseThrow()) {
      assertEquals(name, lease.name());
      assertEquals("Node-A", lease.ownerNode());
      assertTrue(lease.renew(ttl));
    }

    verify(lockStore).tryLock(name, ttl, "Node-A");
    verify(lockStore).renewLock(name, ttl, "Node-A");
    verify(lockStore).unlock(name, "Node-A");
  }

  @Test
  void widthUsesStoredSpellingAndRetainsOverwidthCleanup() {
    var ttl = Duration.ofMinutes(5);
    String maximum = "😀".repeat(64);
    String longName = maximum + "x";
    assertThrows(IllegalArgumentException.class, () -> service.tryAcquire(longName, ttl));
    verifyNoInteractions(lockStore, nodeIdentityProvider);
    when(nodeIdentityProvider.getNodeId()).thenReturn("node");
    String padded = "\u3000" + maximum + "\u3000";
    when(lockStore.tryLock(maximum, ttl, "node")).thenReturn(true);
    assertEquals(maximum, service.tryAcquire(" " + padded + " ", ttl).orElseThrow().name());
    when(lockStore.releaseLeaseFromInactiveNode(longName, "old-owner", Instant.EPOCH))
        .thenReturn(Optional.of(true));
    assertTrue(service.releaseHeldByInactiveNode(longName, "old-owner", Instant.EPOCH));
    verify(lockStore).releaseLeaseFromInactiveNode(longName, "old-owner", Instant.EPOCH);
  }

  @Test
  void rejectsNewControlBearingLeasesBeforeConsultingTheStore() {
    for (String name : new String[] {"\tLease", "Le\rase", "Lease\u0085"}) {
      assertThrows(
          IllegalArgumentException.class, () -> service.tryAcquire(name, Duration.ofMinutes(5)));
    }
    verifyNoInteractions(lockStore, nodeIdentityProvider);
  }

  @Test
  void cleanupUsesOriginalNameAndOldOwner() {
    when(nodeIdentityProvider.getNodeId()).thenReturn("current");
    when(lockStore.releaseLeaseFromInactiveNode(" old\tlease ", "old\towner", Instant.EPOCH))
        .thenReturn(Optional.of(true));
    assertTrue(service.releaseHeldByInactiveNode(" old\tlease ", "old\towner", Instant.EPOCH));
    verify(lockStore).releaseLeaseFromInactiveNode(" old\tlease ", "old\towner", Instant.EPOCH);
  }

  @Test
  void tryAcquire_returnsEmpty_whenStoreLeaseNotAcquired() {
    when(nodeIdentityProvider.getNodeId()).thenReturn("node-1");
    when(lockStore.tryLock("jobArchiver", Duration.ofMinutes(5), "node-1")).thenReturn(false);

    Optional<SingletonLease> lease = service.tryAcquire("jobArchiver", Duration.ofMinutes(5));

    assertTrue(lease.isEmpty());
    verify(lockStore).tryLock("jobArchiver", Duration.ofMinutes(5), "node-1");
  }

  @Test
  void tryAcquire_returnsEmpty_whenStoreThrows() {
    when(nodeIdentityProvider.getNodeId()).thenReturn("node-1");
    doThrow(new RuntimeException("db unavailable"))
        .when(lockStore)
        .tryLock("jobArchiver", Duration.ofMinutes(5), "node-1");

    Optional<SingletonLease> lease = service.tryAcquire("jobArchiver", Duration.ofMinutes(5));

    assertTrue(lease.isEmpty());
    verify(lockStore).tryLock("jobArchiver", Duration.ofMinutes(5), "node-1");
  }

  @Test
  void tryAcquire_retriesTransientFailureBeforeGrantingLease() {
    when(nodeIdentityProvider.getNodeId()).thenReturn("node-1");
    when(lockStore.tryLock("jobArchiver", Duration.ofMinutes(5), "node-1"))
        .thenThrow(new RatchetTransientStoreException("deadlock"))
        .thenReturn(true);

    assertTrue(service.tryAcquire("jobArchiver", Duration.ofMinutes(5)).isPresent());
    verify(lockStore, times(2)).tryLock("jobArchiver", Duration.ofMinutes(5), "node-1");
  }

  @Test
  void tryAcquire_stopsAfterThreeTransientFailures() {
    when(nodeIdentityProvider.getNodeId()).thenReturn("node-1");
    when(lockStore.tryLock("jobArchiver", Duration.ofMinutes(5), "node-1"))
        .thenThrow(new RatchetTransientStoreException("deadlock"));

    assertTrue(service.tryAcquire("jobArchiver", Duration.ofMinutes(5)).isEmpty());
    verify(lockStore, times(3)).tryLock("jobArchiver", Duration.ofMinutes(5), "node-1");
  }

  @Test
  void tryAcquire_stopsWhenRetryFindsLegitimateContention() {
    when(nodeIdentityProvider.getNodeId()).thenReturn("node-1");
    when(lockStore.tryLock("jobArchiver", Duration.ofMinutes(5), "node-1"))
        .thenThrow(new RatchetTransientStoreException("deadlock"))
        .thenReturn(false);

    assertTrue(service.tryAcquire("jobArchiver", Duration.ofMinutes(5)).isEmpty());
    verify(lockStore, times(2)).tryLock("jobArchiver", Duration.ofMinutes(5), "node-1");
  }

  @Test
  void renew_delegatesToStoreForAcquiredLease() {
    SingletonLease lease = new SingletonLease(lockStore, "jobArchiver", "node-1");
    when(lockStore.renewLock("jobArchiver", Duration.ofMinutes(5), "node-1")).thenReturn(true);

    assertTrue(lease.renew(Duration.ofMinutes(5)));
  }

  @Test
  void close_releasesLeaseOnlyOnce() {
    SingletonLease lease = new SingletonLease(lockStore, "jobArchiver", "node-1");

    lease.close();
    lease.close();

    verify(lockStore).unlock("jobArchiver", "node-1");
  }

  @Test
  void renew_returnsFalse_afterClose() {
    SingletonLease lease = new SingletonLease(lockStore, "jobArchiver", "node-1");

    lease.close();

    assertFalse(lease.renew(Duration.ofMinutes(5)));
  }

  @Test
  void tryAcquire_rejectsBlankLeaseName() {
    var ttl = Duration.ofMinutes(5);
    assertThrows(IllegalArgumentException.class, () -> service.tryAcquire("  ", ttl));
    assertThrows(IllegalArgumentException.class, () -> service.tryAcquire("\u3000 \u3000", ttl));
    verifyNoInteractions(lockStore, nodeIdentityProvider);
  }

  @Test
  void tryAcquire_rejectsNonPositiveTtl() {
    assertThrows(
        IllegalArgumentException.class, () -> service.tryAcquire("jobArchiver", Duration.ZERO));
  }

  @Test
  void uniqueLeasesConflictOnTheSameNodeAndCanReacquireAfterExpiry() {
    var locks = new MemoryLock();
    var leases = new SingletonLeaseService(locks, nodeIdentityProvider);
    when(nodeIdentityProvider.getNodeId()).thenReturn("node");
    Duration ttl = Duration.ofMinutes(5);
    var lease = leases.tryAcquireUnique("batch", ttl).orElseThrow();
    assertTrue(leases.tryAcquireUnique("batch", ttl).isEmpty());
    locks.owner = null;
    assertTrue(lease.reacquire(ttl));
    assertEquals(lease.ownerNode(), locks.owner);
    locks.owner = "other";
    assertFalse(lease.reacquire(ttl));
    lease.close();
    locks.owner = null;
    assertFalse(lease.reacquire(ttl));
  }

  @Test
  void uniqueOwnersKeepTheUuidAndWholeCharacters() {
    for (String node : new String[] {"x".repeat(64), "x".repeat(26) + "🚀"}) {
      when(nodeIdentityProvider.getNodeId()).thenReturn(node);
      String owner =
          new SingletonLeaseService(new MemoryLock(), nodeIdentityProvider)
              .tryAcquireUnique("batch", Duration.ofMinutes(5))
              .orElseThrow()
              .ownerNode();
      String suffix = owner.substring(owner.length() - 36);
      assertEquals(
          "x".repeat(node.length() == 64 ? 27 : 26) + "-" + UUID.fromString(suffix), owner);
    }
  }

  private static final class MemoryLock implements LockStore {
    private String owner;

    @Override
    public boolean tryLock(String name, Duration ttl, String nodeId) {
      if (owner != null && !owner.equals(nodeId)) return false;
      owner = nodeId;
      return true;
    }

    @Override
    public void unlock(String name, String nodeId) {
      if (nodeId.equals(owner)) owner = null;
    }

    @Override
    public boolean renewLock(String name, Duration ttl, String nodeId) {
      return nodeId.equals(owner);
    }
  }
}
