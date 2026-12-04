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

import jakarta.persistence.EntityManager;
import jakarta.persistence.Query;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import run.ratchet.api.JobStatus;
import run.ratchet.store.context.AbstractSqlStoreContext;
import run.ratchet.store.dto.JobCompletionPlan;
import run.ratchet.store.dto.OutboxEvent;
import run.ratchet.store.dto.OutboxEventType;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.spi.BatchStore;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.util.RowValues;

class DialectSqlSnapshotTest {
  private static final UUID JOB = UUID.fromString("10765432-98ab-cdef-8123-456789abcdef");
  private static final UUID CHILD = UUID.fromString("27abcdef-9876-5432-8102-030405060708");
  private static final Instant NOW = Instant.parse("2026-01-02T03:04:05.123456Z");

  @ParameterizedTest
  @EnumSource(SqlDialectCodec.class)
  void preservesSqlAndPositionalBindings(SqlDialectCodec dialect) throws IOException {
    try (var file = getClass().getResourceAsStream("/sql-snapshots/" + dialect.name() + ".txt")) {
      assertNotNull(file);
      assertEquals(new String(file.readAllBytes(), StandardCharsets.UTF_8), record(dialect));
    }
  }

  private static String record(SqlDialectCodec dialect) {
    var trace = new StringBuilder();
    var em = mock(EntityManager.class);
    when(em.createNativeQuery(anyString())).thenAnswer(call -> query(trace, call.getArgument(0)));
    var store = mock(JobStore.class);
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
            new JobCompletionPlan.BatchCompletion(1, 1, 0),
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
                return List.<Object[]>of(new Object[] {1, 1, 0, 0});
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
