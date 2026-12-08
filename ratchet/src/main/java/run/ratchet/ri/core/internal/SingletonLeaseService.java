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

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import org.jboss.logging.Logger;
import run.ratchet.api.KeyRule;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.api.internal.KeyCharacters;
import run.ratchet.ri.core.SingletonLease;
import run.ratchet.spi.NodeIdentityProvider;
import run.ratchet.store.spi.LockStore;

/** Acquires expiring cluster-wide leases for work that must run on at most one node at a time. */
@ApplicationScoped
public class SingletonLeaseService {

  private static final int MAX_ACQUISITION_ATTEMPTS = 3;

  private static final Logger log = Logger.getLogger(SingletonLeaseService.class);

  private final LockStore lockStore;
  private final NodeIdentityProvider nodeIdentityProvider;

  protected SingletonLeaseService() {
    this.lockStore = null;
    this.nodeIdentityProvider = null;
  }

  @Inject
  public SingletonLeaseService(
      Instance<LockStore> lockStore, NodeIdentityProvider nodeIdentityProvider) {
    this.lockStore = lockStore.isResolvable() ? lockStore.get() : null;
    this.nodeIdentityProvider = nodeIdentityProvider;
    if (this.lockStore == null) {
      log.info(
          "LockStore capability not advertised by the store — singleton leases degrade to"
              + " single-node semantics (always granted, no cluster-wide coordination)");
    }
  }

  /** Constructor for tests that supply a lock store directly (or {@code null} for no-op leases). */
  public SingletonLeaseService(LockStore lockStore, NodeIdentityProvider nodeIdentityProvider) {
    this.lockStore = lockStore;
    this.nodeIdentityProvider = nodeIdentityProvider;
  }

  /** Returns whether a lock store was resolved for cluster-wide leases. */
  public boolean hasLockStore() {
    return lockStore != null;
  }

  static String requireLeaseName(String leaseName) {
    String normalized = Objects.requireNonNull(leaseName, "leaseName must not be null").trim();
    if (normalized.isEmpty()) {
      throw new IllegalArgumentException("leaseName must not be blank");
    }
    return normalized;
  }

  public static void requirePositiveDuration(Duration duration, String argumentName) {
    Objects.requireNonNull(duration, argumentName + " must not be null");
    if (duration.isZero() || duration.isNegative()) {
      throw new IllegalArgumentException(argumentName + " must be positive");
    }
  }

  /**
   * Releases the lease only if the given node holds it; {@link LockStore#unlock} is owner-scoped.
   * Callers must only pass nodes they have established are dead, for example from a stale
   * heartbeat. The leased work must tolerate a falsely-dead holder that is still running, as it
   * already must after TTL expiry.
   *
   * @return {@code true} if the store's unlock ran without error; {@code false} if there is no lock
   *     store, the node is this node, or the unlock failed
   */
  public boolean releaseHeldBy(String leaseName, String nodeId) {
    String normalizedName = requireLeaseName(leaseName);
    Objects.requireNonNull(nodeId, "nodeId must not be null");
    String owner = KeyRule.NODE_ID.normalizeForLookup(nodeId);
    if (lockStore == null
        || owner.equals(
            KeyRule.NODE_ID.normalizeOptionalForLookup(nodeIdentityProvider.getNodeId()))) {
      return false;
    }
    try {
      lockStore.unlock(normalizedName, owner);
      return true;
    } catch (RuntimeException e) {
      log.warnf(e, "Failed to release singleton lease %s held by node %s", normalizedName, nodeId);
      return false;
    }
  }

  /** An empty result means this lock store cannot perform the guarded release. */
  Optional<Boolean> releaseHeldByInactiveNode(
      String leaseName, String storedOwner, Instant cutoff) {
    if (storedOwner == null || storedOwner.isBlank()) {
      return Optional.of(false);
    }
    if (lockStore == null) {
      return Optional.empty();
    }
    try {
      if (KeyRule.NODE_ID
          .normalizeForLookup(storedOwner)
          .equals(KeyRule.NODE_ID.normalizeOptionalForLookup(nodeIdentityProvider.getNodeId()))) {
        return Optional.of(false);
      }
      return Objects.requireNonNull(
          lockStore.releaseLeaseFromInactiveNode(leaseName, storedOwner, cutoff));
    } catch (RuntimeException e) {
      log.warnf(
          e,
          "Failed to release singleton lease %s held by inactive node %s",
          leaseName,
          storedOwner);
      return Optional.of(false);
    }
  }

  public Optional<SingletonLease> tryAcquire(String leaseName, Duration ttl) {
    KeyCharacters.rejectControls(leaseName, "Lease name");
    String normalizedName = requireLeaseName(leaseName);
    KeyCharacters.requireWidth(normalizedName.strip(), KeyRule.LOCK_NAME.maxLength(), "Lock name");
    requirePositiveDuration(ttl, "ttl");

    String nodeId = KeyRule.NODE_ID.normalizeOptionalForLookup(nodeIdentityProvider.getNodeId());
    if (lockStore == null) {
      // No distributed lock available: grant a perpetually-held no-op lease so leased work (e.g.
      // orphan recovery, which is core) still runs on this node.
      return Optional.of(new SingletonLease(null, normalizedName, nodeId));
    }
    for (int attempt = 1; ; attempt++) {
      try {
        // Each SQL facade call uses REQUIRES_NEW, so a deadlock victim is retried only
        // after its failed transaction has rolled back. Never retry within that transaction.
        if (!lockStore.tryLock(normalizedName, ttl, nodeId)) {
          return Optional.empty();
        }
        return Optional.of(new SingletonLease(lockStore, normalizedName, nodeId));
      } catch (RatchetTransientStoreException e) {
        if (attempt == MAX_ACQUISITION_ATTEMPTS) {
          log.errorf(
              e,
              "Failed to acquire singleton lease %s for node %s after %s attempts",
              normalizedName,
              nodeId,
              attempt);
          return Optional.empty();
        }
        log.warnf(
            e,
            "Transient failure acquiring singleton lease %s for node %s; retrying after attempt"
                + " %s/%s",
            normalizedName,
            nodeId,
            attempt,
            MAX_ACQUISITION_ATTEMPTS);
      } catch (RuntimeException e) {
        log.errorf(e, "Failed to acquire singleton lease %s for node %s", normalizedName, nodeId);
        return Optional.empty();
      }
    }
  }
}
