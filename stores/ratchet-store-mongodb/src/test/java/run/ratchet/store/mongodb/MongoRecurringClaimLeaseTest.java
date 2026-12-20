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
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.mongodb.MongoException;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.NodeTagFilter;
import run.ratchet.api.RecurringMisfirePolicy;
import run.ratchet.api.RecurringOverlapPolicy;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.spi.RecurringJobDefinition;

class MongoRecurringClaimLeaseTest {
  private static final MongoTestFixture fixture = new MongoTestFixture();

  @AfterAll
  static void closeFixture() {
    fixture.close();
  }

  @BeforeEach
  void cleanup() {
    fixture.cleanupStore();
  }

  @Test
  void editBetweenReadAndLeaseIsVisibleOnTheNextClaim() {
    UUID id = create(Instant.now().minusSeconds(60));
    var rows = fixture.database().getCollection("scheduler_recurring_job");
    String updated = "0 15 * * * ?";
    var scan =
        fixture
            .recurringStore()
            .claimRecurringExecutions(
                1,
                "reader",
                NodeTagFilter.NONE,
                Set.of(),
                null,
                master -> {
                  assertEquals(
                      1,
                      rows.updateOne(eq("_id", id), set("cron_expr", updated)).getModifiedCount());
                  return true;
                });
    assertTrue(scan.claims().isEmpty());
    var next = fixture.claimDueMasters(1, "next", NodeTagFilter.NONE);
    assertEquals(1, next.size());
    assertEquals(id, next.get(0).definition().id());
    assertEquals(updated, next.get(0).definition().cronExpr());
  }

  /** The server can take the lease and the reply can still be lost. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aFailedSecondLeaseLeavesNothingClaimed(boolean leaseTaken) {
    UUID first = create(Instant.now().minusSeconds(120));
    UUID second = create(Instant.now().minusSeconds(60));
    AtomicInteger leases = new AtomicInteger();
    MongoException failure = new MongoException("lease failed");
    MongoDatabase database = fixture.database();
    var rows = database.getCollection("scheduler_recurring_job");
    Object wrapped =
        Proxy.newProxyInstance(
            MongoCollection.class.getClassLoader(),
            new Class<?>[] {MongoCollection.class},
            (proxy, method, args) -> {
              if (method.getName().equals("findOneAndUpdate") && leases.incrementAndGet() == 2) {
                if (leaseTaken) invoke(rows, method, args);
                throw failure;
              }
              return invoke(rows, method, args);
            });
    MongoDatabase intercepted =
        (MongoDatabase)
            Proxy.newProxyInstance(
                MongoDatabase.class.getClassLoader(),
                new Class<?>[] {MongoDatabase.class},
                (proxy, method, args) ->
                    method.getName().equals("getCollection")
                            && "scheduler_recurring_job".equals(args[0])
                        ? wrapped
                        : invoke(database, method, args));
    MongoStoreContext context =
        new MongoStoreContext(
            () -> {
              throw new AssertionError();
            },
            intercepted,
            MongoStoreContext.noopMetricsCollector(),
            15);
    MongoRecurringJobOperations operations =
        new MongoRecurringJobOperations(
            context,
            new MongoBusinessKeyReservations(context),
            new MongoJobCrudOperations(context));
    assertSame(
        failure,
        assertThrows(
            MongoException.class,
            () ->
                operations.claimRecurringExecutions(
                    2, "reader", NodeTagFilter.NONE, Set.of(), null, master -> true)));
    var next = fixture.claimDueMasters(2, "next", NodeTagFilter.NONE);
    assertEquals(
        List.of(first, second), next.stream().map(claim -> claim.definition().id()).toList());
  }

  private static Object invoke(Object target, Method method, Object[] args) throws Throwable {
    try {
      return method.invoke(target, args);
    } catch (InvocationTargetException e) {
      throw e.getCause();
    }
  }

  private UUID create(Instant nextFire) {
    UUID id = UUID.randomUUID();
    fixture
        .recurringStore()
        .createRecurring(
            new RecurringJobDefinition(
                id,
                "0 * * * * ?",
                "UTC",
                nextFire,
                false,
                null,
                2,
                0,
                BackoffPolicy.NONE,
                0,
                0,
                new JobPayload("Task", "run", "()V", true, List.of(), null),
                null,
                null,
                null,
                null,
                null,
                Instant.now(),
                null,
                false,
                RecurringMisfirePolicy.defaults(),
                RecurringOverlapPolicy.ALLOW),
            List.of());
    return id;
  }
}
