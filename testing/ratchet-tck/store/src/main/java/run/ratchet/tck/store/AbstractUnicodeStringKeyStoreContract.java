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
package run.ratchet.tck.store;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static run.ratchet.store.spi.ResourcePermitStore.AcquireResult.ACQUIRED;

import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobFilter;
import run.ratchet.api.JobStatus;
import run.ratchet.api.NodeTagFilter;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionEntity;
import run.ratchet.store.entity.JobExecutionEntity.ExecutionStatus;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.NodeEntity;
import run.ratchet.store.migration.SchemaMigrationException;
import run.ratchet.store.spi.ExecutionTargetFilter;
import run.ratchet.store.spi.ExpiredSignalWait;
import run.ratchet.store.util.RowValues;

/** Unicode storage and exact comparison of string keys. */
public abstract class AbstractUnicodeStringKeyStoreContract implements JobStoreContractFixture {
  @BeforeEach
  @AfterEach
  void cleanupUnicodeKeys() {
    cleanupStore();
  }

  @Test
  void guardedLeaseReleaseChecksExactKeysAndTheCurrentHeartbeat() {
    var leases = lockStore();
    var now = Instant.now();
    var cutoff = now.minusSeconds(30);
    var support = leases.releaseLeaseFromInactiveNode("guarded", "owner", cutoff);
    assumeTrue(support.isPresent(), "store does not support guarded lease release");
    assertEquals(Optional.of(false), support);
    var ttl = Duration.ofMinutes(5);
    store().upsertHeartbeat("owner", cutoff.minusSeconds(1));
    store().upsertHeartbeat("other", cutoff.minusSeconds(1));
    assertTrue(leases.tryLock("guarded", ttl, "owner"));
    assertTrue(leases.tryLock("missing", ttl, "unregistered"));

    assertThrows(
        IllegalArgumentException.class,
        () -> leases.releaseLeaseFromInactiveNode("guarded", "\u3000", cutoff));
    assertThrows(
        IllegalArgumentException.class,
        () -> leases.releaseLeaseFromInactiveNode("guarded", null, cutoff));
    assertEquals(
        Optional.of(false), leases.releaseLeaseFromInactiveNode("guarded ", "owner", cutoff));
    assertEquals(
        Optional.of(false), leases.releaseLeaseFromInactiveNode("guarded", "owner ", cutoff));
    assertEquals(
        Optional.of(false), leases.releaseLeaseFromInactiveNode("guarded", "other", cutoff));
    assertEquals(
        Optional.of(false), leases.releaseLeaseFromInactiveNode("missing", "unregistered", cutoff));
    assertTrue(leases.renewLock("missing", ttl, "unregistered"));

    store().upsertHeartbeat("owner", now);
    assertEquals(
        Optional.of(false), leases.releaseLeaseFromInactiveNode("guarded", "owner", cutoff));
    assertTrue(leases.renewLock("guarded", ttl, "owner"));
    assertEquals(
        Optional.of(true),
        leases.releaseLeaseFromInactiveNode("guarded", "owner", now.plusSeconds(1)));
    assertEquals(
        Optional.of(false),
        leases.releaseLeaseFromInactiveNode("guarded", "owner", now.plusSeconds(1)));
    assertTrue(leases.tryLock("guarded", ttl, "replacement"));
    assertEquals(
        Optional.of(false),
        leases.releaseLeaseFromInactiveNode("guarded", "owner", now.plusSeconds(1)));
    assertTrue(leases.renewLock("guarded", ttl, "replacement"));
  }

  /**
   * Raw fixture write representing a pre-0.6.0 lock owner, bypassing current store normalization.
   */
  protected void verifyStoredKeyPreflight(Consumer<String> setLockOwner, Runnable offlineCheck) {
    store().upsertHeartbeat("worker", Instant.now());
    assertTrue(lockStore().tryLock("gate", Duration.ofMinutes(1), "worker"));
    setLockOwner.accept("\u3000worker\u2028");
    var failure = assertThrows(SchemaMigrationException.class, () -> store().validateStoredKeys());
    assertTrue(failure.getMessage().contains("scheduler_lock.owner_node"));
    assertTrue(failure.getMessage().contains("\\u3000worker\\u2028"));
    assertThrows(SchemaMigrationException.class, () -> store().validateStoredKeys());
    assertThrows(SchemaMigrationException.class, offlineCheck::run);
    // Java strip deliberately keeps NBSP. The preflight must use the same rule.
    setLockOwner.accept("\u00a0worker\u00a0");
    offlineCheck.run();
    // Simultaneous first clean starts must both succeed and durably record completion.
    var first = CompletableFuture.runAsync(() -> store().validateStoredKeys());
    var second = CompletableFuture.runAsync(() -> store().validateStoredKeys());
    CompletableFuture.allOf(first, second).join();
    // Raw writes simulate an operator bypass after upgrade. Restarts read the completed marker.
    setLockOwner.accept(" dirty ");
    store().validateStoredKeys();
    assertThrows(SchemaMigrationException.class, offlineCheck::run);
  }

  protected void verifyMixedOwnerCleanup(Connection connection) throws SQLException {
    Instant cutoff = Instant.now().minusSeconds(30);
    store().upsertHeartbeat("a", cutoff.minusSeconds(60));
    store().upsertHeartbeat("A🚀", cutoff.minusSeconds(60));
    store().upsertHeartbeat("fresh", cutoff.plusSeconds(10));

    // Keep the padded spelling on references only. Some databases cannot store both
    // heartbeat keys, even though the claims, permits and reservations are distinct.
    resourcePermitStore().configureResource("mixed-owners", 10, 1000, null);
    var shortOwner = claimWithPermit("short", "a");
    var rocket = claimWithPermit("rocket", "A🚀");
    var padded = claimWithPermit("padded", "A🚀 ");
    var fresh = claimWithPermit("fresh", "fresh");
    var missing = claimWithPermit("missing", "missing");
    var running = claimWithPermit("running", "a");
    for (var id : List.of(shortOwner, rocket, padded, fresh, missing)) {
      assertTrue(store().cancelRunningJob(id, cutoff.plusSeconds(600)));
    }

    var owners = List.of("fresh", "a", "missing", "A🚀");
    assertEquals(2, store().releaseBusinessKeyHolds(owners, cutoff));
    assertEquals(2, resourcePermitStore().cleanupOrphanedPermits(owners, cutoff));
    assertEquals(0, store().releaseBusinessKeyHolds(owners, cutoff));
    assertEquals(0, resourcePermitStore().cleanupOrphanedPermits(owners, cutoff));
    assertTrue(store().findBusinessKeyHolder("short").isEmpty());
    assertTrue(store().findBusinessKeyHolder("rocket").isEmpty());
    assertEquals(padded, store().findBusinessKeyHolder("padded").orElseThrow().id());
    assertEquals(fresh, store().findBusinessKeyHolder("fresh").orElseThrow().id());
    assertEquals(missing, store().findBusinessKeyHolder("missing").orElseThrow().id());
    assertEquals(running, store().findBusinessKeyHolder("running").orElseThrow().id());
    assertEquals(JobStatus.RUNNING, store().getJobStatus(running));

    var survivors = new HashMap<UUID, String>();
    try (var query =
            connection.prepareStatement(
                "SELECT job_id, node_id FROM scheduler_resource_permit WHERE resource_name = 'mixed-owners'");
        var rows = query.executeQuery()) {
      while (rows.next()) {
        survivors.put(RowValues.uuidOrNull(rows.getObject(1)), rows.getString(2));
      }
    }
    assertEquals(
        Map.of(padded, "A🚀 ", fresh, "fresh", missing, "missing", running, "a"), survivors);
  }

  private UUID claimWithPermit(String key, String owner) {
    var job = newPendingJob();
    job.setBusinessKey(key);
    job.setResourceName("mixed-owners");
    var id = persist(job).getId();
    var claim = store().claimNextBatch(1, owner).get(0);
    assertEquals(id, claim.getId());
    assertEquals(
        ACQUIRED,
        resourcePermitStore().tryAcquirePermit("mixed-owners", id, claim.getClaimSeq(), owner));
    return id;
  }

  protected void verifyExactClaimReset() {
    var selected = persist(newPendingJob()).getId();
    var historical = persist(newPendingJob()).getId();
    assertTrue(store().tryPickUpJob(selected, "A🚀"));
    assertTrue(store().tryPickUpJob(historical, "A🚀 "));
    long claim = store().findById(selected).orElseThrow().getClaimSeq();
    long otherClaim = store().findById(historical).orElseThrow().getClaimSeq();

    assertFalse(store().resetRunningJob(selected, "A🚀 ", claim));
    assertFalse(store().resetRunningJob(historical, "A🚀", otherClaim));
    assertFalse(store().resetRunningJob(selected, "A🚀", claim + 1));
    var unchanged = store().findById(selected).orElseThrow();
    assertEquals(JobStatus.RUNNING, unchanged.getStatus());
    assertEquals("A🚀", unchanged.getPickedBy());
    assertEquals(claim, unchanged.getClaimSeq());

    assertTrue(store().resetRunningJob(selected, "A🚀", claim));
    assertFalse(store().resetRunningJob(selected, "A🚀", claim));
    assertEquals(JobStatus.PENDING, store().getJobStatus(selected));
    auditStore().saveExecution(JobExecutionEntity.start(historical, 1, "A🚀 "));
    assertEquals(0, store().resetRunningJobs("A🚀"));
    assertEquals(
        ExecutionStatus.RUNNING,
        auditStore().findExecutionsByJobId(historical, 1, 0).get(0).getStatus());
    var survivor = store().findById(historical).orElseThrow();
    assertEquals(JobStatus.RUNNING, survivor.getStatus());
    assertEquals("A🚀 ", survivor.getPickedBy());
    assertEquals(otherClaim, survivor.getClaimSeq());
    assertEquals(1, store().resetRunningJobs("A🚀 "));
    assertEquals(JobStatus.PENDING, store().getJobStatus(historical));
    // Closing history depends on the queue row still being RUNNING on this owner.
    var closed = auditStore().findExecutionsByJobId(historical, 1, 0).get(0);
    assertEquals(ExecutionStatus.FAILED, closed.getStatus());
    assertEquals(JobExecutionEntity.SHUTDOWN_RELEASE_ERROR_MESSAGE, closed.getErrorMessage());
  }

  // The SPI default preserves legacy cleanup. Built-in stores opt into the cutoff check.
  protected void verifyNodeDeletionCutoff() {
    Instant cutoff = Instant.parse("2026-05-12T12:00:00Z");
    store().upsertHeartbeat("A🚀", cutoff);
    store().upsertHeartbeat("a", cutoff.minusSeconds(1));
    store().upsertHeartbeat("neighbor", cutoff.minusSeconds(1));
    assertEquals(1, store().deleteInactiveNodesByIds(List.of("A🚀", "a"), cutoff));
    assertTrue(store().findNodeById("A🚀").isPresent());
    assertTrue(store().findNodeById("a").isEmpty());
    assertTrue(store().findNodeById("neighbor").isPresent());
  }

  protected void verifyHistoricalNodeCleanup(Connection connection) throws SQLException {
    String historical = "\u3000legacy-worker";
    String current = "legacy-worker";
    Instant cutoff = Instant.parse("2026-05-12T12:00:00Z");
    try (var insert =
        connection.prepareStatement(
            "INSERT INTO scheduler_node (node_id, heartbeat_ts, started_at) VALUES (?, ?, ?)")) {
      insert.setString(1, historical);
      insert.setTimestamp(2, Timestamp.from(cutoff.minusSeconds(60)));
      insert.setTimestamp(3, Timestamp.from(cutoff.minusSeconds(120)));
      assertEquals(1, insert.executeUpdate());
    }
    store().upsertHeartbeat(current, cutoff.plusSeconds(60));

    var stored = store().findInactiveNodesSince(cutoff).stream().map(NodeEntity::getId).toList();
    assertEquals(List.of(historical), stored);
    assertEquals(1, store().deleteInactiveNodesByIds(stored, cutoff));
    assertEquals(
        List.of(current), store().findAllNodes(10).stream().map(NodeEntity::getId).toList());
  }

  protected void verifyHistoricalLeaseOwner(Connection connection) throws SQLException {
    String current = "legacy-worker";
    String historical = current + " ";
    String lease = "retained-lease";
    var ttl = Duration.ofMinutes(5);
    assertTrue(lockStore().tryLock(lease, ttl, current));
    try (var update =
        connection.prepareStatement(
            "UPDATE scheduler_lock SET owner_node = ? WHERE lock_name = ?")) {
      update.setString(1, historical);
      update.setString(2, lease);
      assertEquals(1, update.executeUpdate());
    }
    try (var query =
        connection.prepareStatement(
            "SELECT owner_node FROM scheduler_lock WHERE lock_name = ? AND owner_node = ?")) {
      query.setString(1, lease);
      query.setString(2, current);
      try (var rows = query.executeQuery()) {
        assertTrue(rows.next(), "fixture expects database equality to ignore a trailing space");
        assertEquals(
            historical, rows.getString(1), "fixture must retain the exact stored spelling");
      }
    }
    assertFalse(lockStore().renewLock(lease, ttl, current));
    lockStore().unlock(lease, current);
    assertFalse(lockStore().tryLock(lease, ttl, current));
    try (var query =
        connection.prepareStatement("SELECT owner_node FROM scheduler_lock WHERE lock_name = ?")) {
      query.setString(1, lease);
      try (var rows = query.executeQuery()) {
        assertTrue(rows.next());
        assertEquals(historical, rows.getString(1));
      }
    }
    var cutoff = Instant.now();
    if (lockStore().releaseLeaseFromInactiveNode(lease, "unregistered", cutoff).isEmpty()) {
      return;
    }
    try (var insert =
        connection.prepareStatement(
            "INSERT INTO scheduler_node (node_id, heartbeat_ts, started_at) VALUES (?, ?, ?)")) {
      insert.setString(1, historical);
      insert.setTimestamp(2, Timestamp.from(cutoff.minusSeconds(60)));
      insert.setTimestamp(3, Timestamp.from(cutoff.minusSeconds(120)));
      assertEquals(1, insert.executeUpdate());
    }
    assertEquals(
        Optional.of(true), lockStore().releaseLeaseFromInactiveNode(lease, historical, cutoff));
    assertTrue(lockStore().tryLock(lease, ttl, current));
  }

  protected void verifyHistoricalLeaseName(Connection connection) throws SQLException {
    String current = "retained-lease";
    String historical = current + " ";
    String owner = "legacy-worker";
    var ttl = Duration.ofMinutes(5);
    assertTrue(lockStore().tryLock(current, ttl, owner));
    try (var update =
        connection.prepareStatement(
            "UPDATE scheduler_lock SET lock_name = ?, expires_at = ? WHERE lock_name = ?")) {
      update.setString(1, historical);
      update.setTimestamp(2, Timestamp.from(Instant.EPOCH));
      update.setString(3, current);
      assertEquals(1, update.executeUpdate());
    }
    assertFalse(lockStore().renewLock(current, ttl, owner));
    assertFalse(lockStore().tryLock(current, ttl, owner), "an expired alias must remain distinct");
    lockStore().unlock(current, owner);
    try (var query =
        connection.prepareStatement("SELECT lock_name FROM scheduler_lock WHERE owner_node = ?")) {
      query.setString(1, owner);
      try (var rows = query.executeQuery()) {
        assertTrue(rows.next(), "cleanup must preserve the historical lease");
        assertEquals(historical, rows.getString(1));
      }
    }
    assertTrue(
        lockStore().tryLock(historical, ttl, "next"),
        "an expired lease remains reclaimable by its exact name");
    lockStore().unlock(historical, "next");
    assertTrue(lockStore().tryLock(current, ttl, owner));
  }

  protected void verifyHistoricalReferencesStayWithTheirOwner(Connection connection)
      throws SQLException {
    String current = "legacy-worker";
    String historical = current + " ";
    String businessKey = "retained-work";
    Instant cutoff = Instant.now();
    store().upsertHeartbeat(current, cutoff.minusSeconds(60));

    JobEntity pending = newPendingJob();
    pending.setBusinessKey(businessKey);
    JobEntity saved = persist(pending);
    var claim = store().claimNextBatch(1, current).get(0);
    assertEquals(saved.getId(), claim.getId());
    assertTrue(store().cancelRunningJob(saved.getId(), cutoff.plusSeconds(600)));
    try (var hold =
            connection.prepareStatement(
                "UPDATE scheduler_business_key_reservation SET held_by_node = ? WHERE business_key = ?");
        var permit =
            connection.prepareStatement(
                """
                INSERT INTO scheduler_resource_permit (id, resource_name, job_id, node_id, acquired_at)
                VALUES (?, ?, ?, ?, ?)
                """)) {
      hold.setString(1, historical);
      hold.setString(2, businessKey);
      assertEquals(1, hold.executeUpdate());
      permit.setBytes(1, uuidBytes(UUID.randomUUID()));
      permit.setString(2, "retained-permit");
      permit.setBytes(3, uuidBytes(saved.getId()));
      permit.setString(4, historical);
      permit.setTimestamp(5, Timestamp.from(cutoff.minusSeconds(60)));
      assertEquals(1, permit.executeUpdate());
    }

    assertEquals(0, store().releaseBusinessKeyHolds(List.of(current), cutoff));
    assertEquals(0, resourcePermitStore().cleanupOrphanedPermits(List.of(current), cutoff));
    assertEquals(0, store().releaseBusinessKeyHolds(List.of(historical), cutoff));
    assertEquals(0, resourcePermitStore().cleanupOrphanedPermits(List.of(historical), cutoff));
    assertEquals(0, store().deleteInactiveNodesByIds(List.of(historical), cutoff));
    assertTrue(store().findBusinessKeyHolder(businessKey).isPresent());
    try (var query =
        connection.prepareStatement(
            "SELECT node_id FROM scheduler_resource_permit WHERE resource_name = ?")) {
      query.setString(1, "retained-permit");
      try (var rows = query.executeQuery()) {
        assertTrue(rows.next());
        assertEquals(historical, rows.getString(1));
      }
    }
    assertEquals(1, store().deleteInactiveNodesByIds(List.of(current), cutoff));
  }

  protected void verifyPaddedPermitOwners(Connection connection) throws SQLException {
    String current = "permit-owner";
    String historical = current + " ";
    Instant now = Instant.now();
    Instant cutoff = now.minusSeconds(30);
    Instant old = now.minusSeconds(120);
    store().upsertHeartbeat(current, now);
    UUID liveJob = persist(newPendingJob()).getId();
    assertTrue(store().tryPickUpJob(liveJob, current));
    var permits = resourcePermitStore();
    permits.configureResource("permit-cleanup", 10, 1000, "");
    try (var permit =
        connection.prepareStatement(
            """
            INSERT INTO scheduler_resource_permit (id, resource_name, job_id, node_id, acquired_at)
            VALUES (?, 'permit-cleanup', ?, ?, ?)
            """)) {
      insertOwnerPermit(permit, liveJob, historical, old);
      insertOwnerPermit(permit, liveJob, historical, now);
      insertOwnerPermit(permit, liveJob, current, old);
      assertEquals(1, permits.cleanupPermitsOfMissingNodes(cutoff));
      assertEquals(0, permits.cleanupPermitsOfMissingNodes(cutoff));
      assertEquals(0, permits.cleanupOrphanedPermits(List.of(current)));
      assertEquals(1, permits.cleanupOrphanedPermits(List.of(historical)));
      assertEquals(0, permits.cleanupOrphanedPermits(List.of(historical)));
      assertEquals(0, permits.cleanupOrphanedPermits(List.of(current)));
    }
  }

  private static void insertOwnerPermit(
      PreparedStatement permit, UUID job, String owner, Instant acquiredAt) throws SQLException {
    permit.setBytes(1, uuidBytes(UUID.randomUUID()));
    permit.setBytes(2, uuidBytes(job));
    permit.setString(3, owner);
    permit.setTimestamp(4, Timestamp.from(acquiredAt));
    assertEquals(1, permit.executeUpdate());
  }

  protected void verifyPaddedHeartbeatCollision() {
    Instant now = Instant.parse("2026-05-12T12:00:00Z");
    store().upsertHeartbeat("current-node ", now);
    assertThrows(
        IllegalArgumentException.class,
        () -> store().upsertHeartbeat("current-node", now.plusSeconds(1)));
    assertTrue(store().findNodeById("current-node").isEmpty());
    assertEquals(now, store().findNodeById("current-node ").orElseThrow().getLastHeartbeat());
  }

  private static byte[] uuidBytes(UUID id) {
    return ByteBuffer.allocate(16)
        .putLong(id.getMostSignificantBits())
        .putLong(id.getLeastSignificantBits())
        .array();
  }

  @Test
  void lockNamesAndOwnersRetainTheirExactSpelling() {
    var locks = lockStore();
    var ttl = Duration.ofMinutes(5);
    String historicalName = " key ";
    String historicalOwner = "owner ";

    assertTrue(locks.tryLock(historicalName, ttl, historicalOwner));
    assertTrue(locks.tryLock("key", ttl, "other"));

    assertFalse(locks.tryLock(historicalName, ttl, "owner"));
    assertFalse(locks.renewLock(historicalName, ttl, "owner"));
    assertFalse(locks.renewLock("key", ttl, historicalOwner));
    locks.unlock("key", historicalOwner);
    locks.unlock(historicalName, "owner");

    assertFalse(locks.tryLock(historicalName, ttl, "owner"));
    assertTrue(locks.renewLock("key", ttl, "other"));
    assertTrue(locks.renewLock(historicalName, ttl, historicalOwner));
    locks.unlock(historicalName, historicalOwner);
    assertTrue(locks.tryLock(historicalName, ttl, "other"));

    assertThrows(IllegalArgumentException.class, () -> locks.tryLock(" ", ttl, "owner"));
    assertThrows(IllegalArgumentException.class, () -> locks.renewLock("key", ttl, " "));
    assertThrows(IllegalArgumentException.class, () -> locks.unlock(" ", "other"));
  }

  @Test
  void retainedLockNameCanBeRenewedAndReleasedByExactOwner() {
    String name = "startup:\u3000old\taction";
    String near = "startup:oldaction";
    var locks = lockStore();
    var ttl = Duration.ofMinutes(5);
    assertTrue(locks.tryLock(name, ttl, "old-owner"));
    assertTrue(locks.tryLock(near, ttl, "other-owner"));
    assertFalse(locks.renewLock(name, ttl, "other-owner"));
    assertTrue(locks.renewLock(name, ttl, "old-owner"));
    locks.unlock(name, "other-owner");
    assertFalse(locks.tryLock(name, ttl, "other-owner"));
    locks.unlock(name, "old-owner");
    assertTrue(locks.tryLock(name, ttl, "new-owner"));
    assertTrue(locks.renewLock(near, ttl, "other-owner"));
  }

  @Test
  void nodeHeartbeatLookupAndCleanupUseTheExactKey() {
    Instant now = Instant.parse("2026-05-12T12:00:00Z");
    store().upsertHeartbeat(" k ", now);
    store().upsertHeartbeat(" k ", now.plusSeconds(1));
    assertEquals(" k ", store().findNodeById(" k ").orElseThrow().getId());
    assertEquals(now.plusSeconds(1), store().findNodeById(" k ").orElseThrow().getLastHeartbeat());
    assertEquals(1, store().findAllNodes(10).size());
    assertTrue(store().findNodeById(" k").isEmpty());
    assertTrue(store().findNodeById("k").isEmpty());
    assertEquals(0, store().deleteInactiveNodesByIds(List.of(" k", "k")));
    assertEquals(1, store().deleteInactiveNodesByIds(List.of(" k ")));
    assertThrows(IllegalArgumentException.class, () -> store().upsertHeartbeat(" ", now));
    assertThrows(IllegalArgumentException.class, () -> store().findNodeById(" "));
  }

  @Test
  void retainedControlBearingNodeCanBeReadAndCleanedByExactOwner() {
    String old = "old\tnode";
    String other = "oldnode";
    var ttl = Duration.ofMinutes(5);
    store().upsertHeartbeat(old, Instant.now().minusSeconds(120));
    store().upsertHeartbeat(other, Instant.now());
    assertEquals(old, store().findNodeById(old).orElseThrow().getId());
    assertEquals(other, store().findNodeById(other).orElseThrow().getId());
    assertTrue(lockStore().tryLock("lease", ttl, old));
    lockStore().unlock("lease", other);
    assertFalse(lockStore().tryLock("lease", ttl, other));
    lockStore().unlock("lease", old);
    assertTrue(lockStore().tryLock("lease", ttl, other));
    assertEquals(1, store().deleteInactiveNodesByIds(List.of(old)));
    assertTrue(store().findNodeById(old).isEmpty());
    assertTrue(store().findNodeById(other).isPresent());
  }

  @Test
  void signalWriteAndDeliveryUseExactKeys() {
    var signals = signalStore();
    String canonical = "sig-ā😀";
    String historical = canonical + " ";
    Instant now = Instant.now();
    var canonicalWait = newPendingJob();
    canonicalWait.setStatus(JobStatus.WAITING);
    canonicalWait.setSignalKey(canonical);
    canonicalWait.setSignalTimeout(now.minusSeconds(60));
    var canonicalId = persist(canonicalWait).getId();
    var historicalWait = newPendingJob();
    historicalWait.setStatus(JobStatus.WAITING);
    historicalWait.setSignalKey(historical);
    historicalWait.setSignalTimeout(now.minusSeconds(60));
    var historicalId = persist(historicalWait).getId();
    assertEquals(historical, store().findById(historicalId).orElseThrow().getSignalKey());
    assertThrows(
        IllegalArgumentException.class,
        () ->
            signals.deliverSignalByKey(
                " ", null, null, "APPROVED", null, "caller", now, UUID.randomUUID().toString()));
    assertEquals(
        1,
        signals.deliverSignalByKey(
            canonical, null, null, "APPROVED", null, "caller", now, UUID.randomUUID().toString()));
    assertEquals(JobStatus.PENDING, store().findById(canonicalId).orElseThrow().getStatus());
    assertEquals(JobStatus.WAITING, store().findById(historicalId).orElseThrow().getStatus());

    var expired = signals.findTimedOutSignalJobs(now, 10, null);
    assertEquals(List.of(historicalId), expired.stream().map(ExpiredSignalWait::jobId).toList());
    String storedKey = expired.get(0).signalKey();
    assertEquals(historical, storedKey);
    assertEquals(
        1,
        signals.deliverSignalByKey(
            storedKey, null, null, "APPROVED", null, "caller", now, UUID.randomUUID().toString()));
    var delivered = store().findById(historicalId).orElseThrow();
    assertEquals(JobStatus.PENDING, delivered.getStatus());
    assertEquals(historical, delivered.getSignalKey());
  }

  @Test
  void optimizedClaimPreservesTheExactNodeId() {
    var job = newPendingJob();
    assertThrows(IllegalArgumentException.class, () -> job.setExecutionTarget(" "));
    job.setExecutionTarget(" target ");
    var saved = persist(job);
    assertThrows(
        IllegalArgumentException.class, () -> ExecutionTargetFilter.matching(List.of(" "), false));
    assertThrows(
        IllegalArgumentException.class, () -> ExecutionTargetFilter.excluding(List.of(" "), false));
    var claimed =
        store()
            .claimNextBatchOptimized(
                JobExecutionType.SINGLE,
                1,
                " node ",
                NodeTagFilter.NONE,
                ExecutionTargetFilter.matching(List.of("target "), false));
    assertEquals(List.of(saved.getId()), claimed.stream().map(claim -> claim.id()).toList());
    assertEquals("target", claimed.get(0).executionTarget());
    assertEquals(" node ", store().findById(saved.getId()).orElseThrow().getPickedBy());
  }

  @Test
  void executionTargetClaimsCompareDistinctSpellingsAfterStripping() {
    forDistinctKeys(
        (first, second) -> {
          var firstJob = newPendingJob();
          firstJob.setExecutionTarget(first);
          var secondJob = newPendingJob();
          secondJob.setExecutionTarget(second);
          var firstId = persist(firstJob).getId();
          var secondId = persist(secondJob).getId();

          var claimed =
              store()
                  .claimNextBatchOptimized(
                      JobExecutionType.SINGLE,
                      2,
                      "node",
                      NodeTagFilter.NONE,
                      ExecutionTargetFilter.matching(List.of("\u3000" + second + "\u3000"), false));
          assertEquals(List.of(secondId), claimed.stream().map(claim -> claim.id()).toList());
          assertEquals(JobStatus.PENDING, store().findById(firstId).orElseThrow().getStatus());
        });
  }

  @Test
  void retainedSignalControlCharacterCanStillBeReadAndDelivered() {
    String key = "Ops\tApproval";
    var waiting = newPendingJob();
    waiting.setStatus(JobStatus.WAITING);
    waiting.setSignalKey(key);
    waiting.setSignalTimeout(Instant.now().plusSeconds(600));
    var job = persist(waiting);
    assertEquals(key, store().findById(job.getId()).orElseThrow().getSignalKey());

    var signals = signalStore();
    assertEquals(
        0,
        signals.deliverSignalByKey(
            "OpsApproval",
            null,
            null,
            "APPROVED",
            null,
            "caller",
            Instant.now(),
            UUID.randomUUID().toString()));
    assertEquals(
        1,
        signals.deliverSignalByKey(
            key,
            null,
            null,
            "APPROVED",
            null,
            "caller",
            Instant.now(),
            UUID.randomUUID().toString()));
    assertEquals(JobStatus.PENDING, store().findById(job.getId()).orElseThrow().getStatus());
  }

  @Test
  void unicodeSignalKeyRoundTripsAndWakesJob() {
    var signals = signalStore();
    var job = newPendingJob();
    job.setStatus(JobStatus.WAITING);
    job.setSignalKey("sig-ā中😀");
    job.setSignalTimeout(Instant.now().plusSeconds(600));
    var saved = persist(job);
    assertEquals("sig-ā中😀", store().findById(saved.getId()).orElseThrow().getSignalKey());
    assertEquals(
        1,
        signals.deliverSignalByKey(
            "sig-ā中😀",
            null,
            null,
            "APPROVED",
            null,
            "caller",
            Instant.now(),
            UUID.randomUUID().toString()));
    assertEquals(JobStatus.PENDING, store().findById(saved.getId()).orElseThrow().getStatus());
  }

  @Test
  void unicodeTagIsFoundAndCancelled() {
    var queries = queryStore();
    var saved = persist(newPendingJob());
    store().insertTags(saved.getId(), List.of("tag-ā中😀"));
    assertEquals(List.of(saved.getId()), queries.findJobIdsByTag("tag-ā中😀", 10, 0));
    assertEquals(1, store().cancelJobsByTag("tag-ā中😀"));
    assertEquals(JobStatus.CANCELED, store().findById(saved.getId()).orElseThrow().getStatus());
  }

  @Test
  void unicodeNodeHeartbeatRenewsOneRow() {
    Instant first = Instant.parse("2026-05-12T12:00:00Z");
    store().upsertHeartbeat("node-ā中😀", first);
    store().upsertHeartbeat("node-ā中😀", first.plusSeconds(10));
    var node = store().findNodeById("node-ā中😀").orElseThrow();
    assertEquals("node-ā中😀", node.getId());
    assertEquals(first.plusSeconds(10), node.getLastHeartbeat());
    assertEquals(1, store().findAllNodes(10).size());
  }

  @Test
  void unicodeLockIsAcquiredRenewedAndReleased() {
    var locks = lockStore();
    assertTrue(locks.tryLock("lock-ā中😀", Duration.ofMinutes(5), "owner"));
    assertTrue(locks.renewLock("lock-ā中😀", Duration.ofMinutes(10), "owner"));
    assertFalse(locks.tryLock("lock-ā中😀", Duration.ofMinutes(5), "other"));
    locks.unlock("lock-ā中😀", "owner");
    assertTrue(locks.tryLock("lock-ā中😀", Duration.ofMinutes(5), "other"));
  }

  @Test
  void unicodeBusinessKeyHoldIsReleasedByMatchingClaim() {
    var job = newPendingJob();
    job.setBusinessKey("bk-ā中😀");
    var saved = persist(job);
    var claim = store().claimNextBatch(1, "hold-node").get(0);
    assertEquals(saved.getId(), claim.getId());
    assertTrue(store().cancelRunningJob(saved.getId(), Instant.now().plusSeconds(600)));
    assertTrue(store().findBusinessKeyHolder("bk-ā中😀").isPresent());
    assertTrue(store().releaseBusinessKeyHold(saved.getId(), claim.getClaimSeq()));
    assertTrue(store().findBusinessKeyHolder("bk-ā中😀").isEmpty());
    var replacement = newPendingJob();
    replacement.setBusinessKey("bk-ā中😀");
    persist(replacement);
  }

  @Test
  void unicodeBusinessKeyHoldIsReleasedByExpiredHoldSweep() {
    var job = newPendingJob();
    job.setBusinessKey("bk-ā中😀");
    var saved = persist(job);
    assertEquals(saved.getId(), store().claimNextBatch(1, "hold-node").get(0).getId());
    assertTrue(store().cancelRunningJob(saved.getId(), Instant.now().minusSeconds(60)));
    assertTrue(store().findBusinessKeyHolder("bk-ā中😀").isPresent());
    assertEquals(1, store().deleteExpiredBusinessKeyHolds(Instant.now(), 100));
    assertTrue(store().findBusinessKeyHolder("bk-ā中😀").isEmpty());
    var replacement = newPendingJob();
    replacement.setBusinessKey("bk-ā中😀");
    persist(replacement);
  }

  private void forDistinctKeys(BiConsumer<String, String> check) {
    List<List<String>> pairs =
        List.of(
            List.of("x-a", "X-A"),
            List.of("x-a", "x-ā"),
            List.of("x-ā", "x-a\u0304"),
            List.of("x-😀", "x-😁"),
            List.of("x-😀", "x-"));
    for (var pair : pairs) {
      try {
        check.accept(pair.get(0), pair.get(1));
      } catch (AssertionError failure) {
        throw new AssertionError("Key comparison failed for " + pair, failure);
      } finally {
        cleanupStore();
      }
    }
  }

  @Test
  void locksKeepBothKeys() {
    forDistinctKeys(this::locksKeepBothKeys);
  }

  private void locksKeepBothKeys(String first, String second) {
    var locks = lockStore();
    assertTrue(locks.tryLock(first, Duration.ofMinutes(5), "first-owner"));
    assertTrue(locks.tryLock(second, Duration.ofMinutes(5), "second-owner"));
    assertFalse(locks.tryLock(first, Duration.ofMinutes(5), "second-owner"));
    assertFalse(locks.tryLock(second, Duration.ofMinutes(5), "first-owner"));
    assertTrue(locks.renewLock(first, Duration.ofMinutes(5), "first-owner"));
    assertTrue(locks.renewLock(second, Duration.ofMinutes(5), "second-owner"));
  }

  @Test
  void nodesKeepBothKeys() {
    forDistinctKeys(this::nodesKeepBothKeys);
  }

  private void nodesKeepBothKeys(String first, String second) {
    var store = store();
    Instant now = Instant.now();
    store.upsertHeartbeat(first, now);
    store.upsertHeartbeat(second, now.plusSeconds(1));
    assertEquals(first, store.findNodeById(first).orElseThrow().getId());
    assertEquals(second, store.findNodeById(second).orElseThrow().getId());
    assertEquals(2, store.findAllNodes(10).size());
  }

  @Test
  void businessKeysKeepBothJobs() {
    forDistinctKeys(this::businessKeysKeepBothJobs);
  }

  private void businessKeysKeepBothJobs(String first, String second) {
    var store = store();
    var firstJob = newPendingJob();
    firstJob.setBusinessKey(first);
    var secondJob = newPendingJob();
    secondJob.setBusinessKey(second);
    store.create(firstJob);
    store.create(secondJob);
    assertEquals(firstJob.getId(), store.findBusinessKeyHolder(first).orElseThrow().id());
    assertEquals(secondJob.getId(), store.findBusinessKeyHolder(second).orElseThrow().id());
    assertEquals(first, store.findById(firstJob.getId()).orElseThrow().getBusinessKey());
    assertEquals(second, store.findById(secondJob.getId()).orElseThrow().getBusinessKey());
  }

  @Test
  void tagLookupsKeepBothJobs() {
    forDistinctKeys(this::tagLookupsKeepBothJobs);
  }

  private void tagLookupsKeepBothJobs(String first, String second) {
    var queries = queryStore();
    var store = store();
    var firstJob = newPendingJob();
    var secondJob = newPendingJob();
    store.create(firstJob);
    store.create(secondJob);
    store.insertTags(firstJob.getId(), List.of(first));
    store.insertTags(secondJob.getId(), List.of(second));
    assertEquals(List.of(firstJob.getId()), queries.findJobIdsByTag(first, 10, 0));
    assertEquals(List.of(secondJob.getId()), queries.findJobIdsByTag(second, 10, 0));
    assertEquals(
        List.of(firstJob.getId()),
        queries.searchJobs(JobFilter.builder().tags(first).build(), 10, 0).stream()
            .map(JobEntity::getId)
            .toList());
    assertEquals(
        List.of(secondJob.getId()),
        queries.searchJobs(JobFilter.builder().tags(second).build(), 10, 0).stream()
            .map(JobEntity::getId)
            .toList());
    assertEquals(List.of(first), store.findById(firstJob.getId()).orElseThrow().getTags());
    assertEquals(List.of(second), store.findById(secondJob.getId()).orElseThrow().getTags());
  }

  @Test
  void signalDeliveryKeepsBothKeys() {
    forDistinctKeys(this::signalDeliveryKeepsBothKeys);
  }

  private void signalDeliveryKeepsBothKeys(String first, String second) {
    var signals = signalStore();
    var store = store();
    var firstWaiting = newPendingJob();
    firstWaiting.setStatus(JobStatus.WAITING);
    firstWaiting.setSignalKey(first);
    firstWaiting.setSignalTimeout(Instant.now().plusSeconds(600));
    var secondWaiting = newPendingJob();
    secondWaiting.setStatus(JobStatus.WAITING);
    secondWaiting.setSignalKey(second);
    secondWaiting.setSignalTimeout(Instant.now().plusSeconds(600));
    store.create(firstWaiting);
    store.create(secondWaiting);
    assertEquals(first, store.findById(firstWaiting.getId()).orElseThrow().getSignalKey());
    assertEquals(second, store.findById(secondWaiting.getId()).orElseThrow().getSignalKey());
    assertEquals(
        1,
        signals.deliverSignalByKey(
            first,
            null,
            null,
            "APPROVED",
            null,
            "caller",
            Instant.now(),
            UUID.randomUUID().toString()));
    assertEquals(JobStatus.PENDING, store.findById(firstWaiting.getId()).orElseThrow().getStatus());
    assertEquals(
        JobStatus.WAITING, store.findById(secondWaiting.getId()).orElseThrow().getStatus());
    assertEquals(
        1,
        signals.deliverSignalByKey(
            second,
            null,
            null,
            "APPROVED",
            null,
            "caller",
            Instant.now(),
            UUID.randomUUID().toString()));
    assertEquals(
        JobStatus.PENDING, store.findById(secondWaiting.getId()).orElseThrow().getStatus());
  }

  @Test
  void resourcesKeepBothConfigurations() {
    forDistinctKeys(this::resourcesKeepBothConfigurations);
  }

  private void resourcesKeepBothConfigurations(String first, String second) {
    var resources = resourcePermitStore();
    resources.configureResource(first, 1, 100, "first");
    resources.configureResource(second, 2, 200, "second");
    var firstLimit = resources.findResourceLimit(first).orElseThrow();
    var secondLimit = resources.findResourceLimit(second).orElseThrow();
    assertEquals(first, firstLimit.resourceName());
    assertEquals(second, secondLimit.resourceName());
    assertEquals(1, firstLimit.maxConcurrent());
    assertEquals(2, secondLimit.maxConcurrent());
    assertEquals("first", firstLimit.description());
    assertEquals("second", secondLimit.description());
  }
}
