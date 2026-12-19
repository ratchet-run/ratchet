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

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import org.jboss.logging.Logger;
import run.ratchet.ri.core.internal.SingletonLeaseService;
import run.ratchet.store.spi.LockStore;

/** Handle for an acquired cluster-wide singleton lease. */
public final class SingletonLease implements AutoCloseable {

  private static final Logger log = Logger.getLogger(SingletonLease.class);

  private final LockStore lockStore;
  private final String name;
  private final String ownerNode;
  private final AtomicBoolean closed = new AtomicBoolean();

  /**
   * @param lockStore the backing distributed lock, or {@code null} for a no-op lease. A {@code
   *     null} store models a deployment whose store does not advertise the {@code LockStore}
   *     capability: the lease is perpetually held by this node (single-node semantics, no
   *     cluster-wide coordination), so leased work still runs.
   */
  public SingletonLease(LockStore lockStore, String name, String ownerNode) {
    this.lockStore = lockStore;
    this.name = Objects.requireNonNull(name, "name must not be null");
    this.ownerNode = Objects.requireNonNull(ownerNode, "ownerNode must not be null");
  }

  public String name() {
    return name;
  }

  public String ownerNode() {
    return ownerNode;
  }

  public boolean renew(Duration extension) {
    SingletonLeaseService.requirePositiveDuration(extension, "extension");
    if (closed.get()) {
      return false;
    }
    // A no-op lease (no LockStore) is always considered renewed while open.
    return lockStore == null || lockStore.renewLock(name, extension, ownerNode);
  }

  /**
   * Extends the lease, or takes it again if it has ended and nobody else holds it. {@link #renew}
   * cannot do the second part, because a store may delete an expired lease.
   */
  public boolean reacquire(Duration ttl) {
    if (closed.get()) return false;
    if (lockStore == null) return true;
    boolean held = lockStore.tryLock(name, ttl, ownerNode);
    if (held && closed.get()) {
      // close() may have released the lease just before this call took it again.
      lockStore.unlock(name, ownerNode);
      return false;
    }
    return held;
  }

  @Override
  public void close() {
    if (!closed.compareAndSet(false, true)) {
      return;
    }
    if (lockStore == null) {
      return;
    }

    try {
      lockStore.unlock(name, ownerNode);
    } catch (Exception e) {
      log.warnf(e, "Failed to release singleton lease %s for node %s", name, ownerNode);
    }
  }
}
