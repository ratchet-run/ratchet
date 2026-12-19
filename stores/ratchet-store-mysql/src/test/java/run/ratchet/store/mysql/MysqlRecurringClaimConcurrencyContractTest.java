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
package run.ratchet.store.mysql;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.id.UuidV7Factory;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.tck.store.AbstractJpaRecurringClaimConcurrencyContract;
import run.ratchet.tck.store.JpaContainerFixture;

class MysqlRecurringClaimConcurrencyContractTest
    extends AbstractJpaRecurringClaimConcurrencyContract {

  private final MysqlTestFixture fixture = new MysqlTestFixture();

  /**
   * At REPEATABLE READ, deleting tags that do not exist locks a gap that both nodes insert into.
   */
  @Test
  void nodesThatTagDifferentSchedulesTogetherDoNotDeadlock() throws Exception {
    var executor = Executors.newFixedThreadPool(2);
    try {
      for (int round = 0; round < 60; round++) {
        var barrier = new CyclicBarrier(2);
        List<Future<?>> nodes = new ArrayList<>();
        for (int node = 0; node < 2; node++) {
          var master =
              definition(UuidV7Factory.create(), "0 * * * * ?", Instant.now().plusSeconds(60));
          recurringStore().createRecurring(master, List.of());
          nodes.add(
              executor.submit(
                  () -> {
                    barrier.await(15, TimeUnit.SECONDS);
                    // The fixture retries a deadlock unless the caller owns the transaction.
                    fixture.runInTransaction(
                        () ->
                            recurringStore()
                                .updateRecurring(
                                    master.id(), master, List.of("billing", "reports")));
                    return null;
                  }));
        }
        for (var node : nodes) {
          node.get(15, TimeUnit.SECONDS);
        }
      }
    } finally {
      executor.shutdownNow();
    }
  }

  @Override
  protected JpaContainerFixture fixture() {
    return fixture;
  }

  @Override
  protected RecurringJobStore recurringStore() {
    return (RecurringJobStore) fixture.store();
  }

  @Override
  protected JobPayload noopPayload() {
    return new JobPayload("run.ratchet.tck.store.NoopTask", "run", "()V", true, List.of(), null);
  }

  @Override
  protected void cleanupRecurringStore() {
    fixture.cleanupStore();
  }
}
