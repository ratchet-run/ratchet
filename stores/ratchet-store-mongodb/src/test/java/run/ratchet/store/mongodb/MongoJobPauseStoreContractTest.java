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

import static com.mongodb.client.model.Filters.eq;
import static com.mongodb.client.model.Updates.set;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static run.ratchet.store.mongodb.MongoFieldNames.ID;
import static run.ratchet.store.mongodb.MongoFieldNames.PAUSED_FROM_STATUS;
import static run.ratchet.store.mongodb.MongoFieldNames.STATUS;
import static run.ratchet.store.mongodb.MongoFieldNames.VERSION;

import java.util.List;
import java.util.UUID;
import org.bson.types.Symbol;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobStatus;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.spi.JobStore;
import run.ratchet.tck.store.AbstractJobPauseStoreContract;

/** MongoDB contract test for {@code JobPauseStore} operations. */
class MongoJobPauseStoreContractTest extends AbstractJobPauseStoreContract {

  private static final MongoTestFixture fixture = new MongoTestFixture();

  @Test
  void resumeLeavesAJobPausedFromAnUnknownStatusUnchanged() {
    var jobs = fixture.database().getCollection("scheduler_job");
    for (Object pausedFrom : List.of("PARKED", 42, List.of("PENDING"), new Symbol("PENDING"))) {
      UUID id = persist(newPendingJob()).getId();
      assertTrue(store().transitionToPaused(id, JobStatus.PENDING));
      jobs.updateOne(eq(ID, id), set(PAUSED_FROM_STATUS, pausedFrom));
      Object version = jobs.find(eq(ID, id)).first().get(VERSION);

      var refused =
          assertThrows(IllegalStateException.class, () -> store().transitionFromPausedAtomic(id));
      assertTrue(refused.getMessage().contains(id.toString()), refused.getMessage());

      var after = jobs.find(eq(ID, id)).first();
      assertEquals("PAUSED", after.get(STATUS));
      assertEquals(pausedFrom, after.get(PAUSED_FROM_STATUS));
      assertEquals(version, after.get(VERSION));
      assertEquals(JobStatus.PAUSED, store().findMetadataById(id).orElseThrow().getStatus());
      assertTrue(store().cancelJob(id));
    }
  }

  @AfterAll
  static void closeFixture() {
    fixture.close();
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
