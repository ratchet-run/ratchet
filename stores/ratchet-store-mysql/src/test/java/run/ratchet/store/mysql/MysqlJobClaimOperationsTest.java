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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.*;

import jakarta.persistence.EntityManager;
import jakarta.persistence.Query;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import run.ratchet.api.NodeTagFilter;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.mysql.converter.UuidByteArrayConverter;
import run.ratchet.store.sql.SqlJobCrudOperations;

class MysqlJobClaimOperationsTest {

  @Test
  void partialClaimReadsBackTheExactOwnerAfterAllCandidateIds() {
    var em = mock(EntityManager.class);
    var candidates = mock(Query.class, RETURNS_SELF);
    var locked = mock(Query.class, RETURNS_SELF);
    var update = mock(Query.class, RETURNS_SELF);
    var readBack = mock(Query.class, RETURNS_SELF);
    when(em.createNativeQuery(anyString())).thenReturn(candidates, locked, update, readBack);
    var first = UuidByteArrayConverter.toBytes(new UUID(0, 1));
    var claimed = new JobEntity();
    claimed.setId(new UUID(0, 2));
    var second = UuidByteArrayConverter.toBytes(claimed.getId());
    when(candidates.getResultList()).thenReturn(List.of(first, second));
    when(locked.getResultList()).thenReturn(List.of(new Object[] {second}, new Object[] {first}));
    when(update.executeUpdate()).thenReturn(1);
    when(readBack.getResultList()).thenReturn(List.<Object[]>of(new Object[] {second, 7L}));
    var jobs = mock(SqlJobCrudOperations.class);
    when(jobs.findByIds(List.of(claimed.getId()))).thenReturn(List.of(claimed));
    var operations = new MysqlJobClaimOperations(new MysqlStoreContext(em, null), jobs);

    assertEquals(List.of(claimed), operations.claimNextBatch(2, "A🚀 ", NodeTagFilter.NONE));
    verify(em)
        .createNativeQuery(
            contains(
                "job_id IN (?,?) AND status = 'RUNNING' AND picked_by = ? AND OCTET_LENGTH(picked_by) = ?"));
    var binds = inOrder(readBack);
    binds.verify(readBack).setParameter(1, first);
    binds.verify(readBack).setParameter(2, second);
    binds.verify(readBack).setParameter(3, "A🚀 ");
    binds.verify(readBack).setParameter(4, 6);
    binds.verify(readBack).getResultList();
  }

  @Test
  void claimSelectColumnOrderMatchesNamedRowMapping() {
    List<String> columns = MysqlJobClaimOperations.claimSelectColumnNames();

    assertEquals(
        List.of(
            "job_id",
            "status",
            "job_type",
            "priority",
            "scheduled_time",
            "version",
            "timeout_sec",
            "picked_by",
            "picked_at",
            "business_key",
            "attempts",
            "max_retries",
            "execution_target",
            "depends_on",
            "claim_seq"),
        columns);
    assertEquals(
        Map.ofEntries(
            Map.entry("job_id", 0),
            Map.entry("status", 1),
            Map.entry("job_type", 2),
            Map.entry("priority", 3),
            Map.entry("scheduled_time", 4),
            Map.entry("version", 5),
            Map.entry("timeout_sec", 6),
            Map.entry("picked_by", 7),
            Map.entry("picked_at", 8),
            Map.entry("business_key", 9),
            Map.entry("attempts", 10),
            Map.entry("max_retries", 11),
            Map.entry("execution_target", 12),
            Map.entry("depends_on", 13),
            Map.entry("claim_seq", 14)),
        MysqlJobClaimOperations.claimSelectColumnIndexes());
  }

  @Test
  void claimSelectProjectsDependsOnFromColdMetadata() {
    assertEquals(expectedClaimSelectClause(), MysqlJobClaimOperations.claimSelectClause());
  }

  private static String expectedClaimSelectClause() {
    return "job_id, status, job_type, priority, scheduled_time, version, timeout_sec, picked_by,"
        + " picked_at, business_key, attempts, max_retries, execution_target,"
        + " (SELECT cold_job.depends_on FROM scheduler_job cold_job"
        + " WHERE cold_job.job_id = scheduler_job_queue.job_id) AS depends_on, claim_seq";
  }
}
