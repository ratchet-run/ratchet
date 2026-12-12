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
package run.ratchet.store.spi;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import run.ratchet.api.Incubating;

/**
 * Expiring store-backed lease operations for cluster-wide coordination.
 *
 * <p>Callers normalize new lease names and node IDs before passing them to the store.
 * Implementations compare lease names and owners exactly, including when a caller passes a spelling
 * read from storage. If the database cannot store two distinct names separately, the other spelling
 * remains unavailable while the stored lease exists.
 *
 * <h2>Semantic model: best-effort coordination with caller idempotency</h2>
 *
 * <p>This SPI provides a best-effort distributed lease primitive. It is <em>not</em> a
 * strict-exclusive lock. Implementations MUST reject a second acquirer for the same {@code name}
 * while a lease is live, but they MUST NOT be relied upon to prevent writes from a previous holder
 * whose lease has expired and been reacquired by another node. Such stale-holder writes are a
 * recognised failure mode of expiring-lease coordination; fencing tokens are intentionally omitted
 * from this SPI because atomically verifying a monotonic token on every protected write is beyond
 * what many practical stores can provide without bespoke optimistic-lock machinery.
 *
 * <p>Callers MUST make every operation performed under a lease idempotent with respect to
 * concurrent execution by a subsequent lease holder. In practice, ratchet's protected writes
 * (CAS-based status transitions, upsert-with-version, {@code INSERT...ON DUPLICATE KEY UPDATE}
 * patterns) are idempotent by construction. The specification follows JSR-352 {@code JobRepository}
 * §10 and MicroProfile Fault Tolerance {@code @Retry}, both of which rely on caller idempotency in
 * place of infrastructure fencing.
 *
 * <p><b>Stale-holder recovery path.</b> When a protected write by a former holder commits after the
 * lease has been reacquired, recovery is the responsibility of the framework's stale-RUNNING
 * detection (orphan reset on startup, periodic heartbeat sweeps). The {@code REQUIRES_NEW}
 * transaction boundary on post-execution handlers ensures stale writes do not invalidate the
 * completion ack recorded by the current holder.
 *
 * <p>Successful lease acquisitions, renewals, and releases in the bundled SQL stores survive a
 * rollback of the caller's transaction.
 *
 * <h2>Clock source</h2>
 *
 * <p>Implementations SHOULD derive expiry timestamps from a server-side clock (for example, SQL
 * {@code CURRENT_TIMESTAMP} / {@code NOW(3)} / {@code statement_timestamp()}, or MongoDB {@code
 * $$NOW} inside aggregation-pipeline updates) rather than a client-side clock. Client-side clocks
 * produce split-brain lease acquisition under NTP drift: a skewed client observes a live lease as
 * expired and overwrites it, violating the single-holder invariant at the moment it matters most.
 *
 * <h2>Thread-safety</h2>
 *
 * <p>Implementations MUST be thread-safe. The framework invokes {@code tryLock} concurrently from
 * multiple nodes and periodically re-invokes {@code renewLock} from a scheduled executor while work
 * runs under the lease.
 *
 * @see Incubating
 */
@Incubating
public interface LockStore {

  /**
   * Attempts to acquire the named lease for the specified node with the given time-to-live.
   *
   * <p>Implementations MUST perform acquisition atomically: if two callers race for the same {@code
   * name}, at most one MUST observe {@code true} and the other(s) MUST observe {@code false}.
   * Expiry comparison SHOULD use a server-side clock (see class Javadoc).
   *
   * <p>A previously-held, expired lease MUST be reclaimable by any caller — implementations MUST
   * NOT require the previous holder to {@link #unlock(String, String)} before expiry allows
   * reacquisition.
   *
   * <p>SQL stores run acquisition in its own {@code REQUIRES_NEW} transaction, with any update and
   * fallback insert sharing that transaction.
   *
   * @param name the lease name; MUST be non-null and non-empty
   * @param ttl the time-to-live from the moment of acquisition; MUST be positive
   * @param nodeId identifier of the acquiring node; MUST be non-null
   * @return {@code true} if this caller acquired the lease; {@code false} if a different live owner
   *     holds it or a distinct stored name prevents acquisition
   */
  boolean tryLock(String name, Duration ttl, String nodeId);

  /**
   * Releases the named lease if and only if it is currently held by the specified node.
   *
   * <p>This method MUST be a no-op when invoked with a {@code nodeId} that does not match the
   * current holder. Specifically, it MUST NOT release a lease held by a different owner (for
   * example, after this caller's lease expired and another node acquired). Implementations MUST NOT
   * throw in the non-owner case.
   *
   * <p>SQL stores run release in a {@code REQUIRES_NEW} transaction, independent of the caller's
   * transaction.
   *
   * @param name the lease name; MUST be non-null and non-empty
   * @param nodeId identifier of the releasing node; MUST be non-null
   */
  void unlock(String name, String nodeId);

  /**
   * Releases one lease if the exact stored owner still has a heartbeat before the cutoff.
   * Supporting stores check the heartbeat and remove the exact lease in the same write transaction,
   * serializing the check and deletion with heartbeat updates. For example, a store can lock the
   * owner's node row until commit. A missing heartbeat is not evidence for this operation. Stores
   * that leave this operation unsupported rely on normal lease expiry.
   *
   * @param name exact stored lease name
   * @param storedOwner exact node ID read from storage
   * @param cutoff exclusive heartbeat cutoff
   * @return empty if unsupported, otherwise whether the lease was removed
   */
  default Optional<Boolean> releaseLeaseFromInactiveNode(
      String name, String storedOwner, Instant cutoff) {
    return Optional.empty();
  }

  /**
   * Extends the named lease's expiry by the given duration, if and only if it is currently held by
   * the specified node.
   *
   * <p>Implementations MUST verify current ownership atomically with the expiry update. When the
   * caller is no longer the owner — because its lease expired and another node acquired, or because
   * a cluster operation reassigned ownership — this method MUST return {@code false} without
   * modifying any state. A {@code false} return is the signal to the caller that it MUST stop
   * performing work under this lease.
   *
   * <p>Implementations MUST NOT throw in the non-owner case; a {@code false} return is the
   * contractual response.
   *
   * <p>SQL stores run renewal in a {@code REQUIRES_NEW} transaction, independent of the caller's
   * transaction.
   *
   * @param name the lease name; MUST be non-null and non-empty
   * @param extension duration to add to the current expiry; MUST be positive
   * @param nodeId identifier of the renewing node; MUST be non-null
   * @return {@code true} if the lease was still owned by {@code nodeId} and was extended; {@code
   *     false} if the caller has lost ownership
   */
  boolean renewLock(String name, Duration extension, String nodeId);
}
