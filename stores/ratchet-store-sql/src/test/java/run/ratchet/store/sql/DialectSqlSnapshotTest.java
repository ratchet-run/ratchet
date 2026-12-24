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
package run.ratchet.store.sql;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static run.ratchet.store.sql.SqlDialectCodec.TextColumn.HELD_BY_NODE;
import static run.ratchet.store.sql.SqlDialectCodec.TextColumn.LOCK_NAME;
import static run.ratchet.store.sql.SqlDialectCodec.TextColumn.OWNER_NODE;

import jakarta.persistence.EntityManager;
import jakarta.persistence.Query;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentCaptor;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.JobStatus;
import run.ratchet.api.RecurringMisfirePolicy;
import run.ratchet.api.RecurringOverlapPolicy;
import run.ratchet.store.dto.JobCompletionPlan;
import run.ratchet.store.dto.OutboxEvent;
import run.ratchet.store.dto.OutboxEventType;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.spi.BatchStore;
import run.ratchet.store.spi.RecurringClaim;
import run.ratchet.store.spi.RecurringExecutionPlan;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.store.spi.TagStore;
import run.ratchet.store.sql.SqlOperations.Lifecycle;
import run.ratchet.store.util.RowValues;

class DialectSqlSnapshotTest {
  private static final UUID JOB = UUID.fromString("10765432-98ab-cdef-8123-456789abcdef");
  private static final UUID CHILD = UUID.fromString("27abcdef-9876-5432-8102-030405060708");
  private static final Instant NOW = Instant.parse("2026-01-02T03:04:05.123456Z");

  @ParameterizedTest
  @EnumSource(SqlDialectCodec.class)
  void signalComparisonPreservesDialectLengthUnitsAfterDeliveryFields(SqlDialectCodec dialect) {
    String value = "A🚀 ";
    var key = dialect.exactSignalKey(value);
    assertEquals(
        switch (dialect) {
          case MYSQL -> "signal_key = ? AND CHAR_LENGTH(signal_key) = ?";
          case SQLSERVER -> "q.signal_key = ? AND DATALENGTH(q.signal_key) = ?";
          case POSTGRESQL, ORACLE -> "signal_key = ?";
        },
        key.sql());
    var query = mock(Query.class, RETURNS_SELF);
    key.bind(query, 8);
    verify(query).setParameter(8, value);
    if (dialect == SqlDialectCodec.MYSQL) verify(query).setParameter(9, 3);
    if (dialect == SqlDialectCodec.SQLSERVER) verify(query).setParameter(9, 8);
    verifyNoMoreInteractions(query);
  }

  @ParameterizedTest
  @EnumSource(SqlDialectCodec.class)
  void exactOwnerBindingsPreserveByteLengthsAndTheNextParameter(SqlDialectCodec dialect) {
    var name = dialect.exactTextKey(LOCK_NAME, "a");
    var owner = dialect.exactTextKey(OWNER_NODE, "A🚀");
    var expected =
        switch (dialect) {
          case MYSQL -> List.of("a", 1, "A🚀", 5);
          case SQLSERVER -> List.of("a", 2, "A🚀", 6);
          case POSTGRESQL, ORACLE -> List.of("a", "A🚀");
        };
    var parameters = new ArrayList<>(name.parameters());
    parameters.addAll(owner.parameters());
    assertEquals(expected, parameters);
    var query = mock(Query.class, RETURNS_SELF);
    int next = owner.bind(query, name.bind(query, 2));
    assertEquals(2 + expected.size(), next);
    var sequence = inOrder(query);
    for (int i = 0; i < expected.size(); i++) {
      sequence.verify(query).setParameter(2 + i, expected.get(i));
    }
    verifyNoMoreInteractions(query);
  }

  @ParameterizedTest
  @EnumSource(SqlDialectCodec.class)
  void ownerComparisonRetainsItsSqlAndOrderedParametersAfterInputMutation(SqlDialectCodec dialect) {
    var owners = new ArrayList<>(List.of("a", "A🚀"));
    var comparison = dialect.exactTextKeys(HELD_BY_NODE, owners);
    owners.set(0, "mutated");
    owners.clear();
    var expected =
        switch (dialect) {
          case MYSQL -> List.of("a", 1, "A🚀", 5);
          case SQLSERVER -> List.of("a", 2, "A🚀", 6);
          case POSTGRESQL, ORACLE -> List.of("a", "A🚀");
        };
    var single = ownerEquality(dialect);
    assertEquals(
        switch (dialect) {
          case MYSQL, SQLSERVER -> "((" + single + ") OR (" + single + "))";
          case POSTGRESQL, ORACLE -> "held_by_node IN (?,?)";
        },
        comparison.sql());
    assertEquals(expected, comparison.parameters());
    assertThrows(UnsupportedOperationException.class, () -> comparison.parameters().clear());
    for (int start : List.of(2, 3)) {
      var query = mock(Query.class, RETURNS_SELF);
      int next = comparison.bind(query, start);
      query.setParameter(next, 17L);
      var sequence = inOrder(query);
      for (int i = 0; i < expected.size(); i++) {
        sequence.verify(query).setParameter(start + i, expected.get(i));
      }
      sequence.verify(query).setParameter(start + expected.size(), 17L);
      verifyNoMoreInteractions(query);
    }
  }

  @ParameterizedTest
  @EnumSource(SqlDialectCodec.class)
  void distinguishesOneKeyFromASingletonList(SqlDialectCodec dialect) {
    var key = "A🚀 ";
    var equality = dialect.exactTextKey(HELD_BY_NODE, key);
    var list = dialect.exactTextKeys(HELD_BY_NODE, List.of(key));
    assertEquals(ownerEquality(dialect), equality.sql());
    assertEquals(
        switch (dialect) {
          case MYSQL, SQLSERVER -> "((" + equality.sql() + "))";
          case POSTGRESQL, ORACLE -> "held_by_node IN (?)";
        },
        list.sql());
    assertEquals(
        switch (dialect) {
          case MYSQL -> List.of(key, 6);
          case SQLSERVER -> List.of(key, 8);
          case POSTGRESQL, ORACLE -> List.of(key);
        },
        equality.parameters());
    assertEquals(equality.parameters(), list.parameters());
    assertThrows(
        IllegalArgumentException.class, () -> dialect.exactTextKeys(HELD_BY_NODE, List.of()));
  }

  private static String ownerEquality(SqlDialectCodec dialect) {
    return switch (dialect) {
      case MYSQL -> "held_by_node = ? AND OCTET_LENGTH(held_by_node) = ?";
      case SQLSERVER -> "held_by_node = ? AND DATALENGTH(held_by_node) = ?";
      case POSTGRESQL, ORACLE -> "held_by_node = ?";
    };
  }

  @ParameterizedTest
  @EnumSource(SqlDialectCodec.class)
  void preservesSqlAndPositionalBindings(SqlDialectCodec dialect) throws IOException {
    try (var file = getClass().getResourceAsStream("/sql-snapshots/" + dialect.name() + ".txt")) {
      assertNotNull(file);
      assertEquals(new String(file.readAllBytes(), StandardCharsets.UTF_8), record(dialect));
    }
  }

  @ParameterizedTest
  @EnumSource(SqlDialectCodec.class)
  void recurringPreservationOmitsOnlyTheTargetAssignmentAndBinding(SqlDialectCodec dialect) {
    var context = mock(AbstractSqlStoreContext.class);
    var em = mock(EntityManager.class);
    var query = mock(Query.class, RETURNS_SELF);
    when(context.em()).thenReturn(em);
    when(em.createNativeQuery(anyString())).thenReturn(query);
    when(query.executeUpdate()).thenReturn(1);
    var recurring = recurringOperations(context, dialect, jobs -> {});
    var definition = recurringDefinition(RecurringOverlapPolicy.SKIP);

    assertTrue(recurring.updateRecurringPreservingExecutionTarget(JOB, definition, List.of()));

    var sql = ArgumentCaptor.forClass(String.class);
    verify(em).createNativeQuery(sql.capture());
    String marker =
        switch (dialect) {
          case POSTGRESQL -> "CAST(? AS jsonb)";
          case MYSQL, ORACLE, SQLSERVER -> "?";
        };
    assertEquals(
        """
        UPDATE scheduler_recurring_job SET
          priority = ?, max_retries = ?, backoff_policy = ?, backoff_param_ms = ?, timeout_sec = ?,
          next_fire = CASE WHEN cron_expr = ? AND zone_id = ? THEN next_fire ELSE ? END,
          cron_expr = ?, zone_id = ?,
          payload = %1$s, on_success_payload = %1$s, on_failure_payload = %1$s,
          resource_name = ?, encrypted_payload = ?, misfire_policy = ?,
          max_catch_up_executions = ?, overlap_policy = ?
        WHERE id = ?
        """
            .formatted(marker),
        sql.getValue());
    var sequence = inOrder(query);
    sequence.verify(query).setParameter(1, 2);
    sequence.verify(query).setParameter(2, 3);
    sequence.verify(query).setParameter(3, "FIXED");
    sequence.verify(query).setParameter(4, 42);
    sequence.verify(query).setParameter(5, 21);
    sequence.verify(query).setParameter(6, "0 * * * * ?");
    sequence.verify(query).setParameter(7, "UTC");
    sequence.verify(query).setParameter(8, Timestamp.from(NOW));
    sequence.verify(query).setParameter(9, "0 * * * * ?");
    sequence.verify(query).setParameter(10, "UTC");
    sequence.verify(query).setParameter(11, (Object) null);
    sequence.verify(query).setParameter(12, (Object) null);
    sequence.verify(query).setParameter(13, (Object) null);
    sequence.verify(query).setParameter(14, "resource-a");
    sequence.verify(query).setParameter(15, false);
    sequence.verify(query).setParameter(16, "CATCH_UP");
    sequence.verify(query).setParameter(17, 4);
    sequence.verify(query).setParameter(18, "SKIP");
    verify(query).setParameter(eq(19), argThat(value -> JOB.equals(RowValues.uuidOrNull(value))));
    verify(query, times(19)).setParameter(anyInt(), nullable(Object.class));
    sequence.verify(query).executeUpdate();
  }

  @ParameterizedTest
  @EnumSource(SqlDialectCodec.class)
  void onlyARunOfAScheduleThatSkipsReadsTheEarlierRuns(SqlDialectCodec dialect) {
    for (var policy : RecurringOverlapPolicy.values()) {
      boolean skips = policy == RecurringOverlapPolicy.SKIP;
      var context = mock(AbstractSqlStoreContext.class);
      var em = mock(EntityManager.class);
      var query = mock(Query.class, RETURNS_SELF);
      when(context.em()).thenReturn(em);
      when(em.createNativeQuery(anyString())).thenReturn(query);
      when(query.getResultList()).thenReturn(List.of(JOB));
      var inserted = new ArrayList<JobEntity>();
      var recurring = recurringOperations(context, dialect, inserted::addAll);
      var run = new JobEntity();
      run.setId(CHILD);
      run.setRecurringMasterId(JOB);
      var claim = new RecurringClaim(recurringDefinition(policy), null);

      assertEquals(
          skips ? Set.of(JOB) : Set.of(),
          recurring.commitRecurringExecutions(
              List.of(new RecurringExecutionPlan(claim, List.of(run), NOW.plusSeconds(60)))));

      assertEquals(skips ? List.of() : List.of(run), inserted);
      var statements = ArgumentCaptor.forClass(String.class);
      verify(em, atLeastOnce()).createNativeQuery(statements.capture());
      assertEquals(
          skips ? 1 : 0,
          statements.getAllValues().stream()
              .filter(sql -> sql.contains("terminal_status IS NULL"))
              .count(),
          policy.name());
    }
  }

  private static SqlRecurringJobOperations recurringOperations(
      AbstractSqlStoreContext context,
      SqlDialectCodec dialect,
      Consumer<List<JobEntity>> insertChildren) {
    BiConsumer<String, UUID> reserve = (key, id) -> {};
    return mock(
        SqlRecurringJobOperations.class,
        withSettings()
            .useConstructor(
                context, dialect, "id", "", "", reserve, mock(TagStore.class), insertChildren)
            .defaultAnswer(CALLS_REAL_METHODS));
  }

  private static RecurringJobDefinition recurringDefinition(RecurringOverlapPolicy overlapPolicy) {
    return new RecurringJobDefinition(
        JOB,
        "0 * * * * ?",
        "UTC",
        NOW,
        false,
        null,
        2,
        3,
        BackoffPolicy.FIXED,
        42,
        21,
        null,
        null,
        null,
        null,
        "resource-a",
        "virtual",
        NOW,
        null,
        false,
        RecurringMisfirePolicy.catchUp(4),
        overlapPolicy);
  }

  private static String record(SqlDialectCodec dialect) {
    var trace = new StringBuilder();
    var em = mock(EntityManager.class);
    when(em.createNativeQuery(anyString())).thenAnswer(call -> query(trace, call.getArgument(0)));
    var store = mock(Lifecycle.class);
    var batches = mock(BatchStore.class);
    when(store.markJobSucceeded(eq(JOB), any(), any(), any(), any(), any(), any()))
        .thenReturn(true);
    when(batches.markBatchCompleteIfReady(JOB)).thenReturn(true);
    var dependency =
        new JobCompletionPlan.DependencyTransition(
            CHILD,
            JobStatus.WAITING,
            1,
            NOW,
            JobStatus.PENDING,
            NOW.plusSeconds(5),
            JobExecutionType.CHAIN_STEP);
    var event =
        new OutboxEvent(
            CHILD,
            OutboxEventType.JOB_COMPLETED,
            JOB,
            "business",
            null,
            null,
            null,
            "node",
            NOW,
            15L,
            null,
            1,
            NOW);
    var plan =
        new JobCompletionPlan(
            JOB,
            JobStatus.RUNNING,
            JobStatus.SUCCEEDED,
            "{}",
            "json",
            null,
            2,
            NOW,
            NOW,
            0L,
            0L,
            null,
            new JobCompletionPlan.BatchCompletion(1, 1, 0, 0L),
            List.of(dependency),
            7L,
            1,
            List.of(event),
            CHILD,
            null);
    assertTrue(SqlJobCompletion.commit(em, store, batches, plan, dialect).committed());
    SqlJobCompletion.lockLiveClaim(em, JOB, 7L, dialect);
    SqlJobCompletion.terminalOutcome(em, JOB, 7L, dialect);
    SqlJobCompletion.wasCompletionCommitted(em, JOB, JobStatus.SUCCEEDED, 7L, CHILD, dialect);
    SqlEventOutbox.insert(
        em,
        new OutboxEvent(
            CHILD,
            OutboxEventType.JOB_FAILED,
            JOB,
            null,
            CHILD,
            null,
            null,
            null,
            NOW,
            null,
            "error",
            2,
            NOW),
        dialect);
    SqlEventOutbox.delete(em, List.of(CHILD, JOB), dialect);
    SqlEventOutbox.find(em, NOW, 15);
    var context = mock(AbstractSqlStoreContext.class);
    when(context.em()).thenReturn(em);
    var first = new JobEntity();
    first.setId(JOB);
    first.setIdempotencyKey("a");
    var second = new JobEntity();
    second.setId(CHILD);
    second.setIdempotencyKey("b");
    SqlIdempotencyKeys.reserve(context, List.of(first, second), Timestamp.from(NOW), dialect);
    return trace.toString();
  }

  private static Query query(StringBuilder trace, String sql) {
    trace.append("SQL [").append(sql).append("]\n");
    var query = mock(Query.class, RETURNS_SELF);
    var parameters = new HashMap<Integer, Object>();
    when(query.setParameter(anyInt(), nullable(Object.class)))
        .thenAnswer(
            call -> {
              Object value = call.getArgument(1);
              parameters.put(call.getArgument(0, Integer.class), value);
              trace
                  .append(call.getArgument(0, Integer.class))
                  .append(" = ")
                  .append(display(value))
                  .append('\n');
              return query;
            });
    when(query.setMaxResults(anyInt()))
        .thenAnswer(
            call -> {
              trace.append("maxResults = ").append(call.getArgument(0, Integer.class)).append('\n');
              return query;
            });
    when(query.executeUpdate()).thenReturn(1);
    when(query.getResultList())
        .thenAnswer(
            call -> {
              if (sql.startsWith("SELECT status, version")) {
                Object key = parameters.get(1);
                boolean job = JOB.equals(RowValues.uuidOrNull(key));
                return List.<Object[]>of(new Object[] {job ? "RUNNING" : "WAITING", 1, NOW, 1, 7L});
              }
              if (sql.startsWith("SELECT total_items"))
                return List.<Object[]>of(new Object[] {1, 1, 0, 0, 0L});
              return List.of();
            });
    return query;
  }

  private static String display(Object value) {
    if (value == null) return "null";
    if (value instanceof byte[] bytes) return "byte[]:" + HexFormat.of().formatHex(bytes);
    if (value instanceof Timestamp time) return "Timestamp:" + time.toInstant();
    return value.getClass().getSimpleName() + ":" + value;
  }
}
