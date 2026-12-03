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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import jakarta.persistence.EntityManager;
import jakarta.persistence.Query;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import run.ratchet.store.spi.TerminalOutcome;

class SqlTransactionalCompletionTest {
  private static final UUID ID = UUID.fromString("ace00000-0000-7000-8000-000000000123");

  @Test
  void outcomeTableLocksHotThenColdForBothSqlForms() {
    // A cold row without terminal status and without a hot row violates the store invariant and
    // cannot be created through the public API. Exercise that defensive case here too.
    var cases =
        List.of(
            new OutcomeCase(
                new Object[] {"RUNNING", 7L}, new Object[] {null, 0L}, TerminalOutcome.ROLLED_BACK),
            new OutcomeCase(
                new Object[] {"RUNNING", 8L}, new Object[] {null, 0L}, TerminalOutcome.SUPERSEDED),
            new OutcomeCase(
                new Object[] {"PENDING", 7L}, new Object[] {null, 0L}, TerminalOutcome.SUPERSEDED),
            new OutcomeCase(
                new Object[] {"WAITING", 7L},
                new Object[] {"SUCCEEDED", 7L},
                TerminalOutcome.SUPERSEDED),
            new OutcomeCase(null, new Object[] {"SUCCEEDED", 7L}, TerminalOutcome.COMMITTED),
            new OutcomeCase(null, new Object[] {"SUCCEEDED", 8L}, TerminalOutcome.SUPERSEDED),
            new OutcomeCase(null, new Object[] {"CANCELED", 0L, 7L}, TerminalOutcome.CANCELED),
            new OutcomeCase(null, new Object[] {"CANCELED", 7L, 8L}, TerminalOutcome.SUPERSEDED),
            new OutcomeCase(null, new Object[] {"CANCELED", 7L, null}, TerminalOutcome.SUPERSEDED),
            new OutcomeCase(null, new Object[] {"FAILED", 7L}, TerminalOutcome.SUPERSEDED),
            new OutcomeCase(null, new Object[] {null, 7L}, TerminalOutcome.SUPERSEDED),
            new OutcomeCase(null, null, TerminalOutcome.SUPERSEDED));
    for (var dialect : SqlDialectCodec.values()) {
      boolean sqlServer = dialect == SqlDialectCodec.SQLSERVER;
      for (OutcomeCase test : cases) {
        EntityManager em = mock(EntityManager.class);
        Query hot = mock(Query.class, RETURNS_SELF);
        Query cold = mock(Query.class, RETURNS_SELF);
        String hint = sqlServer ? " WITH (UPDLOCK, ROWLOCK)" : "";
        String suffix = sqlServer ? "" : " FOR UPDATE";
        String hotSql =
            "SELECT status, claim_seq FROM scheduler_job_queue"
                + hint
                + " WHERE job_id = ?"
                + suffix;
        String coldSql =
            "SELECT terminal_status, claim_seq, canceled_claim_seq FROM scheduler_job"
                + hint
                + " WHERE job_id = ?"
                + suffix;
        when(em.createNativeQuery(hotSql)).thenReturn(hot);
        when(em.createNativeQuery(coldSql)).thenReturn(cold);
        when(hot.getResultList()).thenReturn(rows(test.hot()));
        when(cold.getResultList()).thenReturn(rows(test.cold()));
        Object expected = expectedId(dialect);
        assertEquals(test.outcome(), SqlJobCompletion.terminalOutcome(em, ID, 7L, dialect));
        var order = inOrder(em, hot, cold);
        order.verify(em).createNativeQuery(hotSql);
        order.verify(hot).setParameter(1, expected);
        order.verify(hot).getResultList();
        order.verify(em).createNativeQuery(coldSql);
        order.verify(cold).setParameter(1, expected);
        order.verify(cold).getResultList();
      }
    }
  }

  @Test
  void lockLiveClaimFlushesBeforeLockingForBothSqlForms() {
    var cases =
        List.of(
            new ClaimCase(new Object[] {"RUNNING", 7L}, true),
            new ClaimCase(null, false),
            new ClaimCase(new Object[] {"PENDING", 7L}, false),
            new ClaimCase(new Object[] {"RUNNING", 8L}, false));
    for (var dialect : SqlDialectCodec.values()) {
      boolean sqlServer = dialect == SqlDialectCodec.SQLSERVER;
      for (ClaimCase test : cases) {
        EntityManager em = mock(EntityManager.class);
        Query query = mock(Query.class, RETURNS_SELF);
        String sql =
            "SELECT status, claim_seq FROM scheduler_job_queue"
                + (sqlServer ? " WITH (UPDLOCK, ROWLOCK)" : "")
                + " WHERE job_id = ?"
                + (sqlServer ? "" : " FOR UPDATE");
        when(em.createNativeQuery(sql)).thenReturn(query);
        when(query.getResultList()).thenReturn(rows(test.row()));
        Object expected = expectedId(dialect);
        assertEquals(test.live(), SqlJobCompletion.lockLiveClaim(em, ID, 7L, dialect));
        var order = inOrder(em, query);
        order.verify(em).flush();
        order.verify(em).createNativeQuery(sql);
        order.verify(query).setParameter(1, expected);
        order.verify(query).getResultList();
        order.verifyNoMoreInteractions();
      }
    }
  }

  private static Object expectedId(SqlDialectCodec dialect) {
    return dialect == SqlDialectCodec.POSTGRESQL
        ? ID
        : HexFormat.of().parseHex("ace00000000070008000000000000123");
  }

  private record ClaimCase(Object[] row, boolean live) {}

  private static List<Object[]> rows(Object[] row) {
    return row == null ? List.of() : List.<Object[]>of(row);
  }

  private record OutcomeCase(Object[] hot, Object[] cold, TerminalOutcome outcome) {}
}
