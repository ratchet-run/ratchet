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
package run.ratchet.tck.store.schema;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;
import run.ratchet.store.schema.Column;
import run.ratchet.store.schema.DeprecatedArtifact;
import run.ratchet.store.schema.Index;
import run.ratchet.store.schema.LogicalType;
import run.ratchet.store.schema.RatchetSchemaCatalog;
import run.ratchet.store.schema.Table;

class RatchetSchemaCatalogTest {

  @Test
  void schedulerJobDeclaresNullableCancelClaim() {
    Column canceledClaim =
        table("scheduler_job").columns().stream()
            .filter(column -> column.name().equals("canceled_claim_seq"))
            .findFirst()
            .orElseThrow();
    assertEquals(LogicalType.INT64, canceledClaim.type());
    assertTrue(canceledClaim.nullable());
  }

  @Test
  void executionHistoryKeepsClaimAndAcceptedCancellationNullable() {
    Table executions = table("scheduler_job_execution");
    assertTrue(executions.columns().contains(Column.nullable("claim_seq", LogicalType.INT64)));
    assertTrue(
        executions
            .columns()
            .contains(Column.nullable("cancel_accepted_at", LogicalType.TIMESTAMP_TZ)));
  }

  @Test
  void businessKeyReservationDeclaresHoldColumnsAndIndex() {
    Table reservation = table("scheduler_business_key_reservation");
    assertTrue(
        reservation.columns().stream()
            .map(Column::name)
            .toList()
            .containsAll(List.of("held_until", "held_by_node", "held_claim_seq")));
    assertEquals(List.of("held_until"), index(reservation, "idx_bk_held_until").columns());
    for (String name : List.of("held_until", "held_by_node", "held_claim_seq")) {
      assertTrue(
          reservation.columns().stream()
              .filter(column -> column.name().equals(name))
              .findFirst()
              .orElseThrow()
              .nullable());
    }
  }

  @Test
  void storedKeyUpgradeCheckDeclaresAKeyAndCompletionFlag() {
    var check = table("ratchet_upgrade_check");
    assertEquals(List.of("check_name"), check.primaryKey());
    assertEquals(
        List.of("check_name", "completed"), check.columns().stream().map(Column::name).toList());
  }

  @Test
  void resourceWaiterDeclaresOrderWithoutForeignKeys() {
    Table waiter = table("scheduler_resource_waiter");
    assertEquals(List.of("job_id"), waiter.primaryKey());
    assertTrue(waiter.foreignKeys().isEmpty());
    assertEquals(
        List.of("resource_name", "priority", "wait_since", "job_id"),
        index(waiter, "idx_resource_waiter_order").columns());
  }

  @Test
  void partitionSchemaIncludesDurableRowsAndCascadeWithoutJobForeignKey() {
    Table partitions = table("scheduler_partition");
    assertEquals(List.of("set_id", "partition_index"), partitions.primaryKey());
    assertEquals(1, partitions.foreignKeys().size());
    assertEquals("scheduler_partition_set", partitions.foreignKeys().get(0).refTable());
    assertTrue(index(table("scheduler_partition_set"), "uq_partition_set_key").unique());
    assertEquals(List.of("child_job_id"), index(partitions, "idx_partition_child").columns());
    assertEquals(
        List.of("partition_set_id"),
        index(table("scheduler_batch"), "idx_batch_partition_set").columns());
  }

  @Test
  void eventOutboxDeclaresOrderedRecoveryIndex() {
    Table outbox = table("scheduler_event_outbox");
    assertEquals(List.of("event_id"), outbox.primaryKey());
    assertEquals(
        List.of("created_at", "event_id"), index(outbox, "idx_event_outbox_created").columns());
    assertEquals(13, outbox.columns().size());
  }

  @Test
  void schedulerJobQueueIncludesSignalWaitingState() {
    Table queue = table("scheduler_job_queue");

    assertTrue(
        queue.columns().stream().map(Column::name).toList().containsAll(signalColumns()),
        "scheduler_job_queue should declare every signal waiting column");
    assertEquals(
        List.of("signal_key", "status"),
        index(queue, "idx_signal_key_status").columns(),
        "signal key lookup index should match DDL");
    assertEquals(
        List.of("status", "signal_timeout"),
        index(queue, "idx_signal_timeout_status").columns(),
        "signal timeout scan index should match DDL");
    assertEquals(
        List.of("signal_delivery_id"),
        index(queue, "idx_signal_delivery_id").columns(),
        "signal delivery lookup index should match DDL");
    assertTrue(
        RatchetSchemaCatalog.CURRENT_VERSION > 5,
        "catalog version should advance when signal queue metadata is added");
  }

  @Test
  void schedulerRecurringJobIncludesExecutionTarget() {
    Table recurring = table("scheduler_recurring_job");
    Table archive = table("scheduler_recurring_job_archive");

    assertTrue(
        recurring.columns().stream().map(Column::name).toList().contains("execution_target"),
        "scheduler_recurring_job should persist execution_target for occurrence inheritance");
    assertTrue(
        archive.columns().stream().map(Column::name).toList().contains("execution_target"),
        "scheduler_recurring_job_archive should snapshot execution_target");
    assertTrue(
        RatchetSchemaCatalog.CURRENT_VERSION > 7,
        "catalog version should advance when recurring execution_target is added");
  }

  @Test
  void schedulerRecurringJobIncludesPersistedMisfirePolicy() {
    List<String> columns =
        table("scheduler_recurring_job").columns().stream().map(Column::name).toList();

    assertTrue(
        columns.containsAll(List.of("misfire_policy", "max_catch_up_executions")),
        "scheduler_recurring_job should persist the complete misfire policy");
  }

  @Test
  void schedulerRecurringJobIncludesTheOverlapPolicy() {
    Column policy =
        table("scheduler_recurring_job").columns().stream()
            .filter(column -> column.name().equals("overlap_policy"))
            .findFirst()
            .orElseThrow();

    assertFalse(policy.nullable(), "schedules of older versions read as ALLOW");
  }

  @Test
  void schedulerJobDeclaresRecurringMasterAndTraceContext() {
    Table job = table("scheduler_job");
    List<String> columns = job.columns().stream().map(Column::name).toList();

    assertTrue(
        columns.contains("recurring_master_id"),
        "scheduler_job should declare recurring_master_id (DDL v010)");
    assertTrue(
        columns.contains("trace_context"),
        "scheduler_job should declare trace_context (W3C TraceContext captured at enqueue)");

    assertTrue(
        job.foreignKeys().stream().noneMatch(f -> f.column().equals("recurring_master_id")),
        "recurring_master_id must remain unconstrained so lineage survives master archival");

    assertEquals(
        List.of("recurring_master_id", "terminal_status"),
        index(job, "idx_job_recurring_terminal").columns(),
        "recurring master index should match DDL");
  }

  @Test
  void batchReducerAndClaimAreCatalogued() {
    assertTrue(
        table("scheduler_batch").columns().stream()
            .map(Column::name)
            .toList()
            .containsAll(List.of("reducer", "fold_claimed_at", "child_run_time_ms")));
    assertEquals(
        List.of("depends_on", "job_id"),
        index(table("scheduler_job"), "idx_job_depends_on").columns());
  }

  @Test
  void currentVersionTracksTheCombinedSchemaRevision() {
    assertEquals(
        34,
        RatchetSchemaCatalog.CURRENT_VERSION,
        "catalog version should include batch child run time");
  }

  @Test
  void workflowConditionsPersistDefinitionOrder() {
    Table workflowConditions = table("scheduler_workflow_condition");

    assertTrue(
        workflowConditions.columns().stream()
            .map(Column::name)
            .toList()
            .contains("definition_order"),
        "workflow conditions should persist builder registration order");
    assertEquals(
        List.of("parent_job_id", "condition_priority", "definition_order"),
        index(workflowConditions, "idx_workflow_evaluation_order").columns(),
        "workflow evaluation index should follow the routing order");
  }

  @Test
  void dlqAlertLedgerIsRemovedAtMigrationVersionFive() {
    assertTrue(
        RatchetSchemaCatalog.CURRENT.tables().stream()
            .noneMatch(table -> table.name().equals("scheduler_dlq_alerts")),
        "the dead DLQ alert ledger must not remain in the current schema");
    assertTrue(
        RatchetSchemaCatalog.CURRENT.deprecated().stream()
            .anyMatch(
                artifact ->
                    artifact instanceof DeprecatedArtifact.DroppedTable droppedTable
                        && droppedTable.table().equals("scheduler_dlq_alerts")
                        && droppedTable.sinceVersion() == 5),
        "migration V005 must mark scheduler_dlq_alerts as removed");
  }

  @Test
  void nodeInfoIsRemovedAtMigrationVersionNine() {
    assertTrue(
        table("scheduler_node").columns().stream()
            .noneMatch(column -> column.name().equals("node_info")),
        "the never-written node_info column must not remain in the current schema");
    assertTrue(
        RatchetSchemaCatalog.CURRENT.deprecated().stream()
            .anyMatch(
                artifact ->
                    artifact instanceof DeprecatedArtifact.DroppedColumn droppedColumn
                        && droppedColumn.table().equals("scheduler_node")
                        && droppedColumn.column().equals("node_info")
                        && droppedColumn.sinceVersion() == 9),
        "migration V009 must mark scheduler_node.node_info as removed");
  }

  private static List<String> signalColumns() {
    return List.of(
        "signal_key",
        "signal_timeout",
        "signal_payload",
        "signal_payload_type",
        "signal_outcome",
        "signal_rejection_reason",
        "signal_delivered_at",
        "signal_delivered_by",
        "signal_delivery_id");
  }

  private static Table table(String name) {
    return RatchetSchemaCatalog.CURRENT.tables().stream()
        .filter(t -> t.name().equals(name))
        .findFirst()
        .orElseThrow();
  }

  private static Index index(Table table, String name) {
    return table.indexes().stream().filter(i -> i.name().equals(name)).findFirst().orElseThrow();
  }

  @Test
  void queueDeclaresCrashBudget() {
    Column crashCount =
        table("scheduler_job_queue").columns().stream()
            .filter(column -> column.name().equals("crash_count"))
            .findFirst()
            .orElseThrow();
    assertEquals(LogicalType.INT32, crashCount.type());
    assertFalse(crashCount.nullable());
  }

  @Test
  void jobDeclaresRowVersion() {
    Column rowVersion =
        table("scheduler_job").columns().stream()
            .filter(column -> column.name().equals("row_version"))
            .findFirst()
            .orElseThrow();
    assertEquals(LogicalType.INT32, rowVersion.type());
    assertFalse(rowVersion.nullable());
  }
}
