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
package run.ratchet.store.oracle;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static run.ratchet.store.entity.JobExecutionEntity.ORPHAN_RECOVERY_ERROR_MESSAGE;
import static run.ratchet.store.util.BusinessKeyReservations.OWNER_TABLE_QUEUE;

import jakarta.persistence.EntityManager;
import jakarta.persistence.Query;
import java.lang.reflect.Proxy;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.mockito.Answers;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.store.oracle.converter.UuidRawConverter;

class OracleJobDeleteOperationsTest {

  private static final List<UUID> CANDIDATES =
      List.of(new UUID(0, 1), new UUID(0, 2), new UUID(0, 3));

  @Test
  void resetOrphanJobsIncludesNullPickedByRows() {
    List<String> sql = new ArrayList<>();
    OracleStoreContext ctx = new OracleStoreContext(entityManagerCapturingSql(sql), null);
    OracleJobDeleteOperations deletes =
        new OracleJobDeleteOperations(ctx, new OracleBusinessKeyReservations(ctx));

    var result = deletes.resetOrphanJobsBefore(Instant.now().minusSeconds(30), 3, 500);
    assertEquals(3, result.scanned());
    assertEquals(2, result.reset());
    assertEquals(6, sql.size());
    assertTrue(sql.get(0).startsWith("SELECT /*+ NO_OR_EXPAND */ job_id"));
    assertTrue(sql.get(0).contains("picked_by IS NULL OR picked_by NOT IN"));
    assertTrue(sql.get(0).endsWith("ORDER BY picked_at FETCH FIRST 500 ROWS ONLY"));
    assertFalse(sql.get(0).contains("INDEX("));
    assertTrue(sql.get(1).contains("job_id IN (?,?,?) ORDER BY job_id FOR UPDATE"));
    assertTrue(sql.get(2).contains("picked_by IS NULL OR picked_by NOT IN"));
    assertTrue(sql.get(2).endsWith("job_id IN (?,?,?)"));
    assertTrue(sql.get(3).startsWith("UPDATE scheduler_job_execution"));
    assertTrue(
        sql.get(3)
            .endsWith(
                "WHERE status = 'RUNNING' AND cancel_accepted_at IS NULL AND job_id IN (?,?)"));
    assertFalse(sql.get(3).contains("crash_count"));
    assertTrue(sql.get(4).startsWith("UPDATE scheduler_job_queue"));
    assertTrue(sql.get(4).endsWith("job_id IN (?,?) AND crash_count < ?"));
    assertTrue(sql.get(5).endsWith("job_id IN (?,?) AND crash_count >= ?"));
  }

  private static EntityManager entityManagerCapturingSql(List<String> sql) {
    return (EntityManager)
        Proxy.newProxyInstance(
            EntityManager.class.getClassLoader(),
            new Class<?>[] {EntityManager.class},
            (proxy, method, args) -> {
              if ("createNativeQuery".equals(method.getName())) {
                String statement = ((String) args[0]).replaceAll("\\s+", " ").trim();
                return capturingQuery(statement, sql);
              }
              if ("isJoinedToTransaction".equals(method.getName())) {
                return false;
              }
              if ("clear".equals(method.getName())) {
                return null;
              }
              throw new UnsupportedOperationException(method.getName());
            });
  }

  private static Query capturingQuery(String statement, List<String> sql) {
    Map<Integer, Object> parameters = new HashMap<>();
    return (Query)
        Proxy.newProxyInstance(
            Query.class.getClassLoader(),
            new Class<?>[] {Query.class},
            (proxy, method, args) -> {
              return switch (method.getName()) {
                case "setHint" -> proxy;
                case "setParameter" -> {
                  parameters.put((Integer) args[0], args[1]);
                  yield proxy;
                }
                case "getResultList" -> {
                  sql.add(statement);
                  if (statement.contains("FOR UPDATE")) {
                    assertIds(parameters, 1, 3);
                    yield CANDIDATES.stream().map(UuidRawConverter::toBytes).toList();
                  }
                  if (statement.contains("crash_count >= ?")) {
                    assertIds(parameters, 1, 2);
                    assertEquals(3, parameters.get(3));
                    yield List.of();
                  }
                  assertTrue(parameters.get(1) instanceof Timestamp);
                  assertEquals(parameters.get(1), parameters.get(2));
                  if (statement.contains("FETCH FIRST")) {
                    assertEquals(2, parameters.size());
                    yield CANDIDATES.stream().map(UuidRawConverter::toBytes).toList();
                  }
                  assertEquals(5, parameters.size());
                  assertIds(parameters, 3, 3);
                  yield CANDIDATES.subList(0, 2).stream().map(UuidRawConverter::toBytes).toList();
                }
                case "executeUpdate" -> {
                  sql.add(statement);
                  assertEquals(3, parameters.size());
                  if (statement.startsWith("UPDATE scheduler_job_execution")) {
                    assertEquals(ORPHAN_RECOVERY_ERROR_MESSAGE, parameters.get(1));
                    assertIds(parameters, 2, 2);
                    yield 7; // The close count must not become the recovery reset count.
                  }
                  assertIds(parameters, 1, 2);
                  assertEquals(3, parameters.get(3));
                  yield 2;
                }
                default -> throw new UnsupportedOperationException(method.getName());
              };
            });
  }

  private static void assertIds(Map<Integer, Object> parameters, int offset, int count) {
    for (int i = 0; i < count; i++) {
      assertArrayEquals(
          UuidRawConverter.toBytes(CANDIDATES.get(i)), (byte[]) parameters.get(i + offset));
    }
  }

  @Test
  void dlqPurgeLocksOnlyDiscoveredColdIdsBeforeWriting() {
    assertEquals(1, runDlqPurgeWithStaleCandidate(1));
  }

  @Test
  void dlqPurgeSignalsRollbackWhenGuardedDeleteRetainsARecheckedRow() {
    assertThrows(RatchetTransientStoreException.class, () -> runDlqPurgeWithStaleCandidate(0));
  }

  private int runDlqPurgeWithStaleCandidate(int deleted) {
    var em = mock(EntityManager.class);
    var discovery = mock(Query.class, Answers.RETURNS_SELF);
    var recheck = mock(Query.class, Answers.RETURNS_SELF);
    var jobDelete = mock(Query.class, Answers.RETURNS_SELF);
    var reservations = mock(OracleBusinessKeyReservations.class);
    var cutoff = Instant.parse("2020-01-02T03:04:05Z");
    var eligible = new UUID(0, 1);
    var stale = new UUID(0, 2);
    String[] eligibility = new String[1];
    when(em.createNativeQuery(anyString()))
        .thenAnswer(
            invocation -> {
              String sql = invocation.<String>getArgument(0).replaceAll("\\s+", " ").trim();
              assertFalse(
                  sql.contains("scheduler_job_queue"), "DLQ must not lock absent queue keys");
              if (sql.endsWith("ORDER BY job_id FOR UPDATE")) {
                assertTrue(sql.contains(eligibility[0]));
                assertTrue(sql.contains("job_id IN (?,?)"));
                return recheck;
              }
              if (sql.startsWith("DELETE FROM")) {
                assertTrue(sql.contains(eligibility[0]));
                assertTrue(sql.endsWith("job_id IN (?)"));
                return jobDelete;
              }
              assertTrue(sql.contains("terminal_status = 'FAILED'"));
              assertTrue(sql.contains("terminated_at < ?"));
              assertTrue(sql.contains("ps.sealed_generation < pb.generation"));
              eligibility[0] = sql.substring(sql.indexOf("WHERE"));
              return discovery;
            });
    when(discovery.getResultList())
        .thenReturn(List.of(UuidRawConverter.toBytes(stale), UuidRawConverter.toBytes(eligible)));
    when(recheck.getResultList()).thenReturn(List.of(UuidRawConverter.toBytes(eligible)));
    when(jobDelete.executeUpdate()).thenReturn(deleted);

    var operations = new OracleJobDeleteOperations(new OracleStoreContext(em, null), reservations);
    RatchetTransientStoreException failure = null;
    int actual = -1;
    try {
      actual = operations.deleteDlqOlderThan(cutoff);
    } catch (RatchetTransientStoreException actualFailure) {
      failure = actualFailure;
    }

    var order = inOrder(discovery, recheck, reservations, jobDelete);
    order.verify(discovery).getResultList();
    order.verify(recheck).setParameter(1, Timestamp.from(cutoff));
    order.verify(recheck).setParameter(2, UuidRawConverter.toBytes(eligible));
    order.verify(recheck).setParameter(3, UuidRawConverter.toBytes(stale));
    order.verify(recheck).getResultList();
    order.verify(reservations).deleteReservationsByOwners(List.of(eligible), OWNER_TABLE_QUEUE);
    order.verify(jobDelete).setParameter(1, Timestamp.from(cutoff));
    order.verify(jobDelete).setParameter(2, UuidRawConverter.toBytes(eligible));
    order.verify(jobDelete).executeUpdate();
    if (failure != null) {
      throw failure;
    }
    return actual;
  }
}
