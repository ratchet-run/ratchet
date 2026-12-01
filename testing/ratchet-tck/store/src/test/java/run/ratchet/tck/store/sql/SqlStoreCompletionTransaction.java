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
package run.ratchet.tck.store.sql;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;
import java.util.function.Consumer;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobStatus;
import run.ratchet.store.dto.JobCompletionPlan;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.spi.TransactionalCompletionStore;

/** Durable outcome of commitCompletion passing its own store to the SQL completion helper. */
public final class SqlStoreCompletionTransaction {
  private SqlStoreCompletionTransaction() {}

  public static void verify(JobStore store, Consumer<Runnable> rollback) {
    var completion = store.capability(TransactionalCompletionStore.class).orElseThrow();
    var pending = new JobEntity();
    pending.setStatus(JobStatus.PENDING);
    pending.setScheduledTime(Instant.now().plus(1, ChronoUnit.DAYS));
    pending.setJobType(JobExecutionType.SINGLE);
    pending.setIdempotencyKey(UUID.randomUUID().toString());
    pending.setPriority(JobPriority.NORMAL);
    pending.setBackoffPolicy(BackoffPolicy.NONE);
    pending.setPayload(
        new JobPayload("test.StoreBoundary", "check", "()V", false, List.of(), null));
    var id = store.create(pending).getId();
    try {
      assertTrue(store.tryPickUpJob(id, "test-node"));
      var job = store.findById(id).orElseThrow();
      var now = Instant.now();
      var plan =
          new JobCompletionPlan(
              id,
              JobStatus.RUNNING,
              JobStatus.SUCCEEDED,
              null,
              null,
              null,
              job.getAttempts(),
              now,
              now,
              0L,
              0L,
              null,
              null,
              List.of(),
              job.getClaimSeq(),
              null,
              List.of(),
              null,
              null);
      rollback.accept(
          () -> {
            completion.requireJoinedTransaction();
            assertTrue(store.commitCompletion(plan).committed());
            assertEquals(JobStatus.SUCCEEDED, store.findById(id).orElseThrow().getStatus());
          });
      assertEquals(JobStatus.RUNNING, store.findById(id).orElseThrow().getStatus());
      assertTrue(store.commitCompletion(plan).committed());
      assertEquals(JobStatus.SUCCEEDED, store.findById(id).orElseThrow().getStatus());
    } finally {
      store.delete(id);
    }
  }
}
