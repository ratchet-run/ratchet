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
package run.ratchet.store.postgresql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import run.ratchet.api.NodeTagFilter;
import run.ratchet.api.RecurringOverlapPolicy;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.spi.RecurringExecutionPlan;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.store.spi.TagStore;
import run.ratchet.tck.store.AbstractRecurringJobStoreContract;
import run.ratchet.tck.store.JobStoreContractFixture;

class PostgresqlRecurringJobStoreContractTest extends AbstractRecurringJobStoreContract {

  private final PostgresqlTestFixture fixture = new PostgresqlTestFixture();

  @Override
  protected RecurringJobStore recurringStore() {
    return (RecurringJobStore) fixture.store();
  }

  @Override
  protected JobStoreContractFixture jobFixture() {
    return fixture;
  }

  @Override
  protected TagStore tagStore() {
    return (TagStore) fixture.store();
  }

  @Override
  protected JobPayload noopPayload() {
    return new JobPayload("run.ratchet.tck.store.NoopTask", "run", "()V", true, List.of(), null);
  }

  @Override
  protected void cleanupRecurringStore() {
    fixture.cleanupStore();
  }

  @Test
  void recurringTagsCrossTheFiveHundredChildInsertLimit() {
    UUID master = UUID.randomUUID();
    recurringStore()
        .createRecurring(
            definition(master, "0 * * * * ?", Instant.now().minusSeconds(60)), List.of());
    tagStore().insertTags(master, List.of("master", "shared"));
    var claim = jobFixture().claimDueMasters(1, "scheduler", NodeTagFilter.NONE).get(0);
    var children =
        IntStream.range(0, 501)
            .mapToObj(
                index -> {
                  var child =
                      index == 500
                          ? jobFixture().newPendingJob("child", "shared")
                          : jobFixture().newPendingJob();
                  child.setRecurringMasterId(master);
                  return child;
                })
            .toList();
    recurringStore()
        .commitRecurringExecutions(List.of(new RecurringExecutionPlan(claim, children, null)));

    var store = jobFixture().store();
    assertEquals(
        List.of("master", "shared"),
        store.findById(children.get(499).getId()).orElseThrow().getTags().stream()
            .sorted()
            .toList());
    assertEquals(
        List.of("child", "master", "shared"),
        store.findById(children.get(500).getId()).orElseThrow().getTags().stream()
            .sorted()
            .toList());
  }

  @Test
  void recurringPreservationKeepsLiteralTargetAndTheLatestExplicitReplacement()
      throws SQLException {
    UUID id = UUID.randomUUID();
    Instant nextFire = Instant.now().plusSeconds(60);
    String originalCron = "0 * * * * ?";
    String replacementCron = "0 15 * * * ?";
    String literalTarget = "\u2003virtual  ";
    recurringStore().createRecurring(definition(id, originalCron, nextFire), List.of());
    try (var connection = connection();
        var seedTarget =
            connection.prepareStatement(
                "UPDATE scheduler_recurring_job SET execution_target = ? WHERE id = ?");
        var changeCron =
            connection.prepareStatement(
                "UPDATE scheduler_recurring_job SET cron_expr = ? WHERE id = ?")) {
      seedTarget.setString(1, literalTarget);
      seedTarget.setObject(2, id);
      assertEquals(1, seedTarget.executeUpdate());
      var desired = recurringStore().getRecurring(id).orElseThrow();
      assertEquals(literalTarget, desired.executionTarget());
      changeCron.setString(1, replacementCron);
      changeCron.setObject(2, id);
      assertEquals(1, changeCron.executeUpdate());

      assertTrue(recurringStore().updateRecurringPreservingExecutionTarget(id, desired, List.of()));
      assertEquals(originalCron, recurringStore().getRecurring(id).orElseThrow().cronExpr());
      assertEquals(literalTarget, rawExecutionTarget(connection, id));

      assertTrue(
          recurringStore()
              .updateRecurring(id, definition(id, replacementCron, nextFire), List.of()));
      assertTrue(recurringStore().updateRecurringPreservingExecutionTarget(id, desired, List.of()));
      assertEquals(originalCron, recurringStore().getRecurring(id).orElseThrow().cronExpr());
      assertNull(rawExecutionTarget(connection, id));
    }
  }

  private Connection connection() throws SQLException {
    var container = fixture.container();
    return DriverManager.getConnection(
        container.getJdbcUrl(), container.getUsername(), container.getPassword());
  }

  private static String rawExecutionTarget(Connection connection, UUID id) throws SQLException {
    try (var query =
        connection.prepareStatement(
            "SELECT execution_target FROM scheduler_recurring_job WHERE id = ?")) {
      query.setObject(1, id);
      try (var result = query.executeQuery()) {
        assertTrue(result.next());
        return result.getString(1);
      }
    }
  }

  @Override
  protected void commitRecurringPlansWithLaterFailure(List<RecurringExecutionPlan> plans) {
    var second = plans.get(1);
    // SQL inserts children before advancing masters. Make those inserts valid, then fail
    // at the second master's archive statement after the first master's UPDATE completed.
    var validPlans =
        List.of(
            plans.get(0), new RecurringExecutionPlan(second.claim(), List.of(), second.nextFire()));
    fixture.failBeforeRecurringArchiveAfterAdvance(
        () -> recurringStore().commitRecurringExecutions(validPlans));
  }

  @Test
  void supportsSkippingOverlappingRuns() {
    assertTrue(recurringStore().supportsOverlapPolicy(RecurringOverlapPolicy.SKIP));
  }
}
