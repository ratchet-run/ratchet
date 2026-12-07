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
package run.ratchet.store.mongodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.spi.ResourcePermitStore.AcquireResult;
import run.ratchet.tck.store.AbstractNodeStoreContract;

/** MongoDB contract test for {@code NodeStore} operations. */
class MongoNodeStoreContractTest extends AbstractNodeStoreContract {

  private static final MongoTestFixture fixture = new MongoTestFixture();

  @AfterAll
  static void closeFixture() {
    fixture.close();
  }

  @Test
  void periodicCleanupRechecksTheRefreshedHeartbeatAtMillisecondPrecision() {
    var store = fixture.store();
    var permits = resourcePermitStore();
    String node = "refreshed";
    String key = "refreshed-hold";
    String resource = "refreshed-resource";
    Instant cutoff = Instant.parse("2026-06-01T12:00:00.123Z");
    store.upsertHeartbeat(node, cutoff.minusSeconds(1));
    var held = newPendingJob();
    held.setBusinessKey(key);
    store.create(held);
    var heldClaim = store.claimNextBatch(1, node).get(0);
    assertTrue(store.cancelRunningJob(heldClaim.getId(), Instant.now().plusSeconds(3600)));
    permits.configureResource(resource, 1, 1000, null);
    var job = newPendingJob();
    job.setResourceName(resource);
    store.create(job);
    var claimed = store.claimNextBatch(1, node).get(0);
    assertEquals(
        AcquireResult.ACQUIRED,
        permits.tryAcquirePermit(resource, claimed.getId(), claimed.getClaimSeq(), node));
    assertEquals(1, store.resetRunningJobs(node));
    List<String> candidates =
        store.findInactiveNodesSince(cutoff).stream().map(n -> n.getId()).toList();
    assertEquals(List.of(node), candidates);

    store.upsertHeartbeat(node, cutoff);
    assertEquals(0, permits.cleanupOrphanedPermits(candidates, cutoff));
    assertEquals(0, store.releaseBusinessKeyHolds(candidates, cutoff));
    assertEquals(0, store.deleteInactiveNodesByIds(candidates, cutoff));
    assertTrue(store.findBusinessKeyHolder(key).isPresent());

    // The refreshed heartbeat is after the fractional cutoff, but BSON stores both in one
    // millisecond.
    Instant fractionalCutoff = cutoff.plusNanos(1);
    store.upsertHeartbeat(node, cutoff.plusNanos(2));
    assertEquals(0, permits.cleanupOrphanedPermits(candidates, fractionalCutoff));
    assertEquals(0, store.releaseBusinessKeyHolds(candidates, fractionalCutoff));
    assertEquals(0, store.deleteInactiveNodesByIds(candidates, fractionalCutoff));
    assertTrue(store.findBusinessKeyHolder(key).isPresent());

    Instant nextMillisecond = cutoff.plusMillis(1);
    assertEquals(1, permits.cleanupOrphanedPermits(candidates, nextMillisecond));
    assertEquals(1, store.releaseBusinessKeyHolds(candidates, nextMillisecond));
    assertEquals(1, store.deleteInactiveNodesByIds(candidates, nextMillisecond));
  }

  @Override
  public JobStore store() {
    return fixture.store();
  }

  @Override
  public JobEntity newPendingJob() {
    return fixture.newPendingJob();
  }

  @Override
  public JobEntity newBatchParentJob() {
    return fixture.newBatchParentJob();
  }

  @Override
  public void cleanupStore() {
    fixture.cleanupStore();
  }
}
