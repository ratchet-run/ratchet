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
import java.util.UUID;
import org.jboss.logging.Logger;
import run.ratchet.api.KeyRule;
import run.ratchet.api.exception.RatchetTransientStoreException;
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

  public static void requirePositiveDuration(Duration duration, String argumentName) {
    Objects.requireNonNull(duration, argumentName + " must not be null");
    if (duration.isZero() || duration.isNegative()) {
      throw new IllegalArgumentException(argumentName + " must be positive");
    }
  }

  /** Custom stores without guarded release rely on normal lease expiry. */
  boolean releaseHeldByInactiveNode(String leaseName, String storedOwner, Instant cutoff) {
    if (lockStore == null || storedOwner == null || storedOwner.isBlank()) {
      return false;
    }
    try {
      if (KeyRule.NODE_ID
          .normalizeForLookup(storedOwner)
          .equals(KeyRule.NODE_ID.normalizeOptionalForLookup(nodeIdentityProvider.getNodeId()))) {
        return false;
      }
      return lockStore.releaseLeaseFromInactiveNode(leaseName, storedOwner, cutoff).orElse(false);
    } catch (RuntimeException e) {
      log.warnf(
          e,
          "Failed to release singleton lease %s held by inactive node %s",
          leaseName,
          storedOwner);
      return false;
    }
  }

  public Optional<SingletonLease> tryAcquire(String leaseName, Duration ttl) {
    String name = validate(leaseName, ttl);
    return tryAcquire(
        name, ttl, KeyRule.NODE_ID.normalizeOptionalForLookup(nodeIdentityProvider.getNodeId()));
  }

  /** Like {@link #tryAcquire}, but a live lease also stops other callers on this node. */
  public Optional<SingletonLease> tryAcquireUnique(String leaseName, Duration ttl) {
    String name = validate(leaseName, ttl);
    String owner =
        DefaultNodeIdentityProvider.withSuffix(
            KeyRule.NODE_ID.normalizeOptionalForLookup(nodeIdentityProvider.getNodeId()),
            "-" + UUID.randomUUID());
    return tryAcquire(name, ttl, owner);
  }

  private static String validate(String leaseName, Duration ttl) {
    String normalizedName =
        KeyRule.LOCK_NAME.normalize(
            Objects.requireNonNull(leaseName, "leaseName must not be null"));
    requirePositiveDuration(ttl, "ttl");

    return normalizedName;
  }

  private Optional<SingletonLease> tryAcquire(String normalizedName, Duration ttl, String nodeId) {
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
