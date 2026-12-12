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

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import run.ratchet.api.Incubating;
import run.ratchet.store.entity.NodeEntity;

/**
 * Cluster node registration and health monitoring operations.
 *
 * <p>Node IDs are exact store keys. Application entry points normalize new IDs before calling the
 * store. Lookups and cleanup of historical rows use the spelling stored in the database.
 */
@Incubating
public interface NodeStore {
  /**
   * Fails before workers start if stored keys require reconciliation. Bundled stores record
   * successful verification once per database. Custom stores may override this startup hook.
   * Transaction attribute: {@code REQUIRES_NEW}.
   */
  default void validateStoredKeys() {}

  /**
   * Inserts or updates a node heartbeat. Transaction attribute: {@code REQUIRED}.
   *
   * @param nodeId stable identity of the heartbeating node; never {@code null} or blank
   * @param ts heartbeat timestamp recorded against the row; never {@code null}
   * @throws IllegalArgumentException if a database with padded key equality has a different ID
   *     colliding with the given ID
   */
  void upsertHeartbeat(String nodeId, Instant ts);

  /**
   * Finds a node by id. Transaction attribute: {@code SUPPORTS}.
   *
   * @param nodeId stable identity of the node to look up
   * @return matching node, or {@link Optional#empty()} when no row exists for {@code nodeId}
   */
  Optional<NodeEntity> findNodeById(String nodeId);

  /**
   * Finds inactive nodes. Transaction attribute: {@code SUPPORTS}.
   *
   * @param cutoff nodes whose last heartbeat is strictly before this instant are considered
   *     inactive; never {@code null}
   * @return inactive node rows, never {@code null}
   */
  List<NodeEntity> findInactiveNodesSince(Instant cutoff);

  /**
   * Finds persisted nodes. Transaction attribute: {@code SUPPORTS}.
   *
   * @param limit maximum number of node rows to return
   * @return up to {@code limit} node rows ordered by last heartbeat descending; never {@code null}
   */
  List<NodeEntity> findAllNodes(int limit);

  /**
   * Deletes inactive node rows. Transaction attribute: {@code REQUIRED}.
   *
   * <p>Unlike {@link #deleteInactiveNodesByIds}, this does not keep a node that still has
   * business-key holds. The orphan scan does not call it.
   *
   * @param cutoff nodes whose last heartbeat is strictly before this instant are deleted; never
   *     {@code null}
   * @return number of node rows deleted
   */
  int deleteInactiveNodesSince(Instant cutoff);

  /**
   * Deletes the resolved inactive node rows by id, except nodes that still have a business-key
   * hold. Transaction attribute: {@code REQUIRED}.
   *
   * <p>A node keeps its row while a hold of one of its cancelled claims is left, for example one
   * that {@link JobBulkStore#releaseBusinessKeyHolds} skipped because another transaction had it
   * locked. The orphan scan then finds the node again on its next run and retries the release. Read
   * the remaining holds with a read that neither skips nor waits for a locked hold row, then delete
   * only the other nodes. A transactional store does both in one transaction.
   *
   * <p>Implementors MUST override this method; it is abstract precisely because a silent {@code
   * UnsupportedOperationException} default would defer the failure from compile time to
   * orphan-recovery runtime.
   *
   * @param nodeIds resolved inactive node identities to delete; never {@code null}, may be empty
   * @return number of node rows deleted (zero when {@code nodeIds} is empty)
   */
  int deleteInactiveNodesByIds(Collection<String> nodeIds);

  /**
   * Performs periodic cleanup for the given IDs if their current heartbeat is strictly before
   * cutoff. Built-in stores bind the check to the write. The default preserves the legacy cleanup
   * behavior for existing implementations.
   */
  default int deleteInactiveNodesByIds(Collection<String> nodeIds, Instant cutoff) {
    return deleteInactiveNodesByIds(nodeIds);
  }

  /**
   * Returns the current database server time for clock skew detection. Transaction attribute:
   * {@code SUPPORTS}.
   *
   * @return database server time at the moment of the call; never {@code null}
   */
  Instant getDatabaseTime();
}
