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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;

import jakarta.persistence.Query;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import run.ratchet.api.NodeTagFilter;
import run.ratchet.store.spi.ExecutionTargetFilter;

class JobClaimSqlSupportTest {

  @Test
  void buildTagFilterSqlOmitsEmptyTagClausesIndependently() {
    assertEquals("", JobClaimSqlSupport.buildTagFilterSql(NodeTagFilter.NONE, "q"));

    assertEquals(
        "\n  AND EXISTS (SELECT 1 FROM scheduler_job_tag t WHERE t.job_id = q.job_id"
            + " AND t.tag IN (?,?))",
        JobClaimSqlSupport.buildTagFilterSql(
            new NodeTagFilter(List.of("fast", "io"), List.of()), "q"));

    assertEquals(
        "\n  AND NOT EXISTS (SELECT 1 FROM scheduler_job_tag t WHERE t.job_id = q.job_id"
            + " AND t.tag IN (?))",
        JobClaimSqlSupport.buildTagFilterSql(new NodeTagFilter(List.of(), List.of("gpu")), "q"));
  }

  @Test
  void bindTagFilterBindsRequiredTagsThenExcludedTags() {
    Query query = mock(Query.class);

    int next =
        JobClaimSqlSupport.bindTagFilter(
            query, new NodeTagFilter(List.of("fast", "io"), List.of("gpu")), 3);

    assertEquals(6, next);
    InOrder order = inOrder(query);
    order.verify(query).setParameter(3, "fast");
    order.verify(query).setParameter(4, "io");
    order.verify(query).setParameter(5, "gpu");
  }

  @Test
  void executionTargetFilterStripsInputsAndMatchesStoredTargetsExactly() {
    var allowed = ExecutionTargetFilter.matching(List.of(" gpu "), false);
    var excluded = ExecutionTargetFilter.excluding(List.of(" gpu "), true);

    assertTrue(allowed.matches("gpu"));
    assertFalse(allowed.matches(" gpu "));
    assertFalse(allowed.matches(null));
    assertFalse(excluded.matches("gpu"));
    assertTrue(excluded.matches(" gpu "));
    assertTrue(excluded.matches(null));
  }

  @Test
  void targetFiltersDistinguishAHistoricalLongNameFromItsPrefix() {
    String boundary = "😀".repeat(32);
    String historical = boundary + "x";
    var allowed = ExecutionTargetFilter.matching(List.of(historical), false);
    var excluded = ExecutionTargetFilter.excluding(List.of(historical), false);
    assertTrue(allowed.matches(historical));
    assertFalse(allowed.matches(boundary));
    assertFalse(excluded.matches(historical));
    assertTrue(excluded.matches(boundary));
  }

  @Test
  void claimFiltersKeepHistoricalTargetsDistinct() {
    String legacy = "Ops\tQueue";
    var allowed = ExecutionTargetFilter.matching(List.of(legacy), false);
    var excluded = ExecutionTargetFilter.excluding(List.of(legacy), false);
    assertTrue(allowed.matches(legacy));
    assertFalse(allowed.matches("OpsQueue"));
    assertFalse(excluded.matches(legacy));
    assertTrue(excluded.matches("OpsQueue"));
  }

  @Test
  void buildExecutionTargetFilterSqlMatchesNothingShortCircuitsToContradiction() {
    assertEquals(
        "\n  AND 1 = 0",
        JobClaimSqlSupport.buildExecutionTargetFilterSql(
            ExecutionTargetFilter.matching(List.of(), false),
            "execution_target",
            SqlDialectCodec.POSTGRESQL));
  }

  @Test
  void buildExecutionTargetFilterSqlExplicitTargetsWithoutNullUsesIn() {
    assertEquals(
        "\n  AND execution_target IN (?,?)",
        JobClaimSqlSupport.buildExecutionTargetFilterSql(
            ExecutionTargetFilter.matching(List.of("gpu", "fast"), false),
            "execution_target",
            SqlDialectCodec.POSTGRESQL));
  }

  @Test
  void buildExecutionTargetFilterSqlExclusionWithoutNullUsesNotIn() {
    assertEquals(
        "\n  AND execution_target NOT IN (?)",
        JobClaimSqlSupport.buildExecutionTargetFilterSql(
            ExecutionTargetFilter.excluding(List.of("gpu"), false),
            "execution_target",
            SqlDialectCodec.POSTGRESQL));
  }

  @Test
  void buildExecutionTargetFilterSqlEmptyExclusionWithoutNullRequiresNonNull() {
    assertEquals(
        "\n  AND execution_target IS NOT NULL",
        JobClaimSqlSupport.buildExecutionTargetFilterSql(
            ExecutionTargetFilter.excluding(List.of(), false),
            "execution_target",
            SqlDialectCodec.POSTGRESQL));
  }

  @Test
  void mysqlExecutionTargetFilterAddsPaddingGuardToIndexedMembership() {
    assertEquals(
        "\n  AND (q.execution_target IN (?,?) AND OCTET_LENGTH(q.execution_target)"
            + " = OCTET_LENGTH(RTRIM(q.execution_target)))",
        JobClaimSqlSupport.buildExecutionTargetFilterSql(
            ExecutionTargetFilter.matching(List.of("gpu", "fast"), false),
            "q.execution_target",
            SqlDialectCodec.MYSQL));
  }

  @Test
  void sqlServerExecutionTargetExclusionNegatesExactMembershipBeforeAddingNulls() {
    assertEquals(
        "\n  AND (NOT (execution_target IN (?) AND DATALENGTH(execution_target)"
            + " = DATALENGTH(RTRIM(execution_target))) OR execution_target IS NULL)",
        JobClaimSqlSupport.buildExecutionTargetFilterSql(
            ExecutionTargetFilter.excluding(List.of("gpu"), true),
            "execution_target",
            SqlDialectCodec.SQLSERVER));
  }

  @Test
  void bindExecutionTargetFilterBindsExplicitTargetsInOrder() {
    Query query = mock(Query.class);

    int next =
        JobClaimSqlSupport.bindExecutionTargetFilter(
            query, ExecutionTargetFilter.matching(List.of("gpu", "fast"), false), 2);

    assertEquals(4, next);
    InOrder order = inOrder(query);
    order.verify(query).setParameter(2, "gpu");
    order.verify(query).setParameter(3, "fast");
  }

  @Test
  void buildBoostedOrderByUsesDialectProvidedOverdueMinutesExpression() {
    assertEquals(
        "priority DESC, scheduled_time ASC, job_id ASC",
        JobClaimSqlSupport.buildBoostedOrderBy("scheduled_time", "age_minutes", 0));

    assertEquals(
        "(priority + FLOOR(GREATEST(0, age_minutes) / ?)) DESC, scheduled_time ASC, job_id ASC",
        JobClaimSqlSupport.buildBoostedOrderBy("scheduled_time", "age_minutes", 15));

    assertEquals(
        "(priority + FLOOR(GREATEST(0, TIMESTAMPDIFF(MINUTE, scheduled_time, NOW(3))) / ?))"
            + " DESC, scheduled_time ASC, job_id ASC",
        JobClaimSqlSupport.buildBoostedOrderBy(
            "scheduled_time", "TIMESTAMPDIFF(MINUTE, scheduled_time, NOW(3))", 15));
  }

  @Test
  void buildBoostedOrderByQualifiesPriorityAndJobIdWithColumnPrefix() {
    assertEquals(
        "q.priority DESC, q.scheduled_time ASC, q.job_id ASC",
        JobClaimSqlSupport.buildBoostedOrderBy("q.scheduled_time", "age_minutes", 0, "q."));

    assertEquals(
        "(q.priority + FLOOR(GREATEST(0, age_minutes) / ?)) DESC, q.scheduled_time ASC,"
            + " q.job_id ASC",
        JobClaimSqlSupport.buildBoostedOrderBy("q.scheduled_time", "age_minutes", 15, "q."));
  }

  @Test
  void buildBoostedOrderByRejectsUnsafeFragments() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            JobClaimSqlSupport.buildBoostedOrderBy(
                "scheduled_time", "age_minutes); DELETE FROM scheduler_job_queue; --", 15));
  }

  @Test
  void buildBoostedOrderByRejectsUnsafeColumnPrefix() {
    assertThrows(
        IllegalArgumentException.class,
        () -> JobClaimSqlSupport.buildBoostedOrderBy("scheduled_time", "age_minutes", 15, "q; --"));
  }

  @Test
  void reorderByIdPreservesRequestedOrderAndSkipsMissingRows() {
    UUID first = UUID.fromString("00000000-0000-0000-0000-000000000001");
    UUID second = UUID.fromString("00000000-0000-0000-0000-000000000002");
    UUID missing = UUID.fromString("00000000-0000-0000-0000-000000000003");
    Row row1 = new Row(first, "first");
    Row row2 = new Row(second, "second");

    assertEquals(
        List.of(row2, row1),
        JobClaimSqlSupport.reorderById(
            List.of(row1, row2), List.of(second, missing, first), Row::id));
  }

  private record Row(UUID id, String label) {}
}
