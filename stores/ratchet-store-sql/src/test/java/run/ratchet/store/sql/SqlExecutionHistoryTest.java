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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import jakarta.persistence.EntityManager;
import jakarta.persistence.Query;
import java.io.StringReader;
import java.sql.Clob;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import run.ratchet.store.entity.JobLogEntity;
import run.ratchet.store.entity.JobLogEntity.LogLevel;

class SqlExecutionHistoryTest {
  @Test
  void oracleSkipsJobsDeletedBeforeTheLock() {
    var em = appendWithDeletedJobs(SqlDialectCodec.ORACLE);
    verify(em).createNativeQuery(contains("ORDER BY job_id FOR UPDATE"));
  }

  @Test
  void sqlServerLocksTheJobPrimaryKeyBeforeAppend() {
    var em = appendWithDeletedJobs(SqlDialectCodec.SQLSERVER);
    verify(em)
        .createNativeQuery(
            contains("REPEATABLEREAD, ROWLOCK, FORCESEEK(pk_scheduler_job(job_id))"));
  }

  private EntityManager appendWithDeletedJobs(SqlDialectCodec codec) {
    var ctx = mock(AbstractSqlStoreContext.class);
    var em = mock(EntityManager.class, RETURNS_DEEP_STUBS);
    var query = mock(Query.class, RETURNS_SELF);
    when(ctx.em()).thenReturn(em);
    when(em.createNativeQuery(anyString())).thenReturn(query);
    var first = UUID.randomUUID();
    var second = UUID.randomUUID();
    when(query.getResultList())
        .thenReturn(
            List.of(
                new Object[] {codec.uuid(first), false}, new Object[] {codec.uuid(second), false}))
        .thenReturn(List.of());

    var history = new SqlExecutionHistory(ctx, codec);
    var lines =
        List.of(
            new JobLogEntity(first, Instant.now(), LogLevel.INFO, "first"),
            new JobLogEntity(second, Instant.now(), LogLevel.INFO, "second"));
    assertEquals(0, history.appendLogs(lines));
    verify(em).createNativeQuery(contains("WHERE job_id IN (?,?) ORDER BY job_id"));
    verify(query, never()).executeUpdate();
    return em;
  }

  @Test
  void sqlServerLocksBothPrimaryKeysBeforeDelete() {
    var ctx = mock(AbstractSqlStoreContext.class);
    var em = mock(EntityManager.class, RETURNS_DEEP_STUBS);
    when(ctx.em()).thenReturn(em);
    when(em.createNativeQuery(anyString())).thenReturn(mock(Query.class, RETURNS_SELF));
    var deletes =
        new SqlJobDeletes(ctx, SqlDialectCodec.SQLSERVER, mock(SqlBusinessKeyReservations.class));
    deletes.deleteJobsByIds(List.of(UUID.randomUUID(), UUID.randomUUID()));

    for (String table : List.of("scheduler_job_queue", "scheduler_job")) {
      verify(em)
          .createNativeQuery(
              contains(table + " WITH (UPDLOCK, ROWLOCK, FORCESEEK(pk_" + table + "(job_id)))"));
    }
  }

  @Test
  void oracleQuotesLevelAndReadsEmptyClob() throws SQLException {
    var ctx = mock(AbstractSqlStoreContext.class);
    var em = mock(EntityManager.class, RETURNS_DEEP_STUBS);
    var query = mock(Query.class, RETURNS_SELF);
    when(ctx.em()).thenReturn(em);
    when(em.createNativeQuery(anyString())).thenReturn(query);
    var jobId = UUID.randomUUID();
    var id = UUID.randomUUID();
    var ts = Instant.now();
    var message = mock(Clob.class);
    when(message.getCharacterStream()).thenReturn(new StringReader(""));
    Object[] row = {
      SqlDialectCodec.binaryUuid(id),
      SqlDialectCodec.binaryUuid(jobId),
      Timestamp.from(ts),
      "INFO",
      message,
      null,
      0,
      0
    };
    when(query.getResultList()).thenReturn(List.<Object[]>of(row));

    var history = new SqlExecutionHistory(ctx, SqlDialectCodec.ORACLE);
    var lines = history.findLogsByJobId(jobId, 3, 2);

    verify(em).createNativeQuery(contains("\"level\""));
    verify(query).setParameter(1, SqlDialectCodec.binaryUuid(jobId));
    var line = lines.get(0);
    assertEquals(id, line.getId());
    assertEquals(jobId, line.getJobId());
    assertEquals(ts, line.getTs());
    assertEquals(LogLevel.INFO, line.getLevel());
    assertEquals("", line.getMessage());
    assertNull(line.getMdc());
  }
}
