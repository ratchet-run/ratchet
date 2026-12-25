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
package run.ratchet.store.schema;

import static run.ratchet.store.schema.Column.nullable;
import static run.ratchet.store.schema.Column.required;
import static run.ratchet.store.schema.LogicalType.BOOLEAN;
import static run.ratchet.store.schema.LogicalType.INT32;
import static run.ratchet.store.schema.LogicalType.INT64;
import static run.ratchet.store.schema.LogicalType.JSON;
import static run.ratchet.store.schema.LogicalType.TEXT;
import static run.ratchet.store.schema.LogicalType.TIMESTAMP_TZ;
import static run.ratchet.store.schema.LogicalType.UUID;

import java.util.ArrayList;
import java.util.List;
import run.ratchet.store.schema.DeprecatedArtifact.DroppedColumn;
import run.ratchet.store.schema.DeprecatedArtifact.DroppedIndex;
import run.ratchet.store.schema.DeprecatedArtifact.DroppedTable;

/**
 * Canonical schema definition covering every persistent table in the Ratchet scheduler schema. The
 * catalog is the source of truth for the cross-store schema-conformance contract — any conforming
 * store must satisfy every PK, FK, column type, and index declared here for every table.
 *
 * <p>Generated columns ({@code target_class}, {@code method_name} on {@code scheduler_job} and
 * {@code scheduler_recurring_job}) are intentionally omitted because their MySQL {@code STORED} vs
 * PostgreSQL {@code STORED} expressions are introspection-asymmetric and not part of the
 * conformance contract.
 *
 * <p>Five columns are intentionally omitted because their physical types diverge across stores with
 * no single satisfying {@link LogicalType}: {@code scheduler_batch.progress_hook} (MySQL JSON vs PG
 * TEXT), {@code scheduler_job_log.mdc} (MySQL JSON vs PG TEXT), and {@code
 * scheduler_job_archive.job_result} / {@code .properties} / {@code .extension_state} (MySQL JSON vs
 * PG TEXT). The conformance contract verifies presence and conformance, not exclusivity — omitting
 * these does not weaken the contract.
 */
public final class RatchetSchemaCatalog {

  /**
   * Revision of this catalog's conformance contract. It is independent of the bundled SQL migration
   * ledger versions.
   */
  public static final int CURRENT_VERSION = 35;

  public static final SchemaSpec CURRENT =
      new SchemaSpec(
          CURRENT_VERSION,
          List.of(
              schedulerJob(),
              schedulerJobQueue(),
              schedulerNode(),
              schedulerLock(),
              schedulerResourceLimit(),
              schedulerRecurringJob(),
              schedulerRecurringJobArchive(),
              schedulerBusinessKeyReservation(),
              schedulerIdempotencyKey(),
              schedulerJobTag(),
              schedulerBatch(),
              schedulerPartitionSet(),
              schedulerPartition(),
              schedulerBatchMetrics(),
              schedulerJobExecution(),
              schedulerJobCompletionReceipt(),
              schedulerJobLog(),
              schedulerJobArchive(),
              schedulerWorkflowCondition(),
              schedulerResourcePermit(),
              schedulerResourceWaiter(),
              schedulerJobProperties(),
              schedulerJobExtensionState(),
              schedulerEventOutbox(),
              storedKeyUpgradeCheck()),
          deprecatedArtifacts());

  private RatchetSchemaCatalog() {}

  private static Table storedKeyUpgradeCheck() {
    return Table.builder("ratchet_upgrade_check")
        .column(required("check_name", TEXT))
        .column(required("completed", INT32))
        .primaryKey("check_name")
        .build();
  }

  private static Table schedulerEventOutbox() {
    return Table.builder("scheduler_event_outbox")
        .column(required("event_id", UUID))
        .column(required("event_type", TEXT))
        .column(required("job_id", UUID))
        .column(nullable("business_key", TEXT))
        .column(nullable("recurring_master_id", UUID))
        .column(nullable("job_type", TEXT))
        .column(nullable("priority", TEXT))
        .column(nullable("node_id", TEXT))
        .column(required("event_ts", TIMESTAMP_TZ))
        .column(nullable("execution_time_ms", INT64))
        .column(nullable("error_message", TEXT))
        .column(required("retry_attempt", INT32))
        .column(required("created_at", TIMESTAMP_TZ))
        .primaryKey("event_id")
        .index(Index.of("idx_event_outbox_created", "created_at", "event_id"))
        .build();
  }

  private static Table schedulerIdempotencyKey() {
    return Table.builder("scheduler_idempotency_key")
        .column(required("idempotency_key", TEXT))
        .column(required("original_job_id", UUID))
        .column(required("reserved_at", TIMESTAMP_TZ))
        .primaryKey("idempotency_key")
        .build();
  }

  private static Table schedulerJob() {
    return Table.builder("scheduler_job")
        .column(required("row_version", INT32))
        .column(required("job_id", UUID))
        .column(required("job_type", TEXT))
        .column(required("priority", INT32))
        .column(required("max_retries", INT32))
        .column(required("backoff_policy", TEXT))
        .column(required("backoff_param_ms", INT32))
        .column(required("timeout_sec", INT32))
        .column(required("cron_expr", TEXT))
        .column(required("zone_id", TEXT))
        .column(required("payload", JSON))
        .column(nullable("params", JSON))
        .column(required("idempotency_key", TEXT))
        .column(nullable("business_key", TEXT))
        .column(nullable("resource_name", TEXT))
        .column(nullable("execution_target", TEXT))
        .column(nullable("on_success_payload", JSON))
        .column(nullable("on_failure_payload", JSON))
        .column(nullable("depends_on", UUID))
        .column(nullable("superseded_by", UUID))
        .column(required("created_at", TIMESTAMP_TZ))
        .column(nullable("caller_principal", TEXT))
        .column(nullable("recurring_master_id", UUID))
        .column(nullable("trace_context", JSON))
        // V005 cold survivors / additions.
        .column(required("claim_seq", INT64))
        .column(nullable("canceled_claim_seq", INT64))
        .column(nullable("completion_token", UUID))
        .column(nullable("terminal_status", TEXT))
        .column(nullable("terminal_error", TEXT))
        .column(nullable("total_attempts", INT32))
        .column(nullable("terminated_at", TIMESTAMP_TZ))
        .column(nullable("execution_start_time", TIMESTAMP_TZ))
        .column(nullable("execution_end_time", TIMESTAMP_TZ))
        .column(nullable("execution_duration_ms", INT64))
        .column(nullable("queue_wait_ms", INT64))
        .column(nullable("job_result", JSON))
        .column(nullable("result_type", TEXT))
        .column(required("encrypted_payload", BOOLEAN))
        .column(nullable("encryption_key_id", TEXT))
        .primaryKey("job_id")
        .index(Index.unique("uk_idempotency_key", "idempotency_key"))
        .index(Index.of("idx_job_depends_on", "depends_on", "job_id"))
        .index(Index.of("idx_job_superseded_by", "superseded_by"))
        .index(Index.of("idx_job_business_key", "business_key"))
        .index(Index.of("idx_job_created_at", "created_at"))
        .index(Index.of("idx_job_terminal", "terminal_status", "terminated_at"))
        .index(Index.of("idx_job_recurring_terminal", "recurring_master_id", "terminal_status"))
        .index(Index.of("idx_job_encryption_key_id", "encryption_key_id"))
        .build();
  }

  private static Table schedulerJobQueue() {
    return Table.builder("scheduler_job_queue")
        .column(required("job_id", UUID))
        .column(required("status", TEXT))
        .column(required("job_type", TEXT))
        .column(required("priority", INT32))
        .column(required("scheduled_time", TIMESTAMP_TZ))
        .column(nullable("business_key", TEXT))
        .column(required("timeout_sec", INT32))
        .column(required("max_retries", INT32))
        .column(required("attempts", INT32))
        .column(nullable("picked_by", TEXT))
        .column(nullable("picked_at", TIMESTAMP_TZ))
        .column(nullable("paused_from_status", TEXT))
        .column(nullable("last_error", TEXT))
        .column(required("claim_seq", INT64))
        .column(required("crash_count", INT32))
        .column(nullable("target_missing_since", TIMESTAMP_TZ))
        .column(required("version", INT32))
        .column(required("updated_at", TIMESTAMP_TZ))
        .column(nullable("signal_key", TEXT))
        .column(nullable("signal_timeout", TIMESTAMP_TZ))
        .column(nullable("signal_payload", TEXT))
        .column(nullable("signal_payload_type", TEXT))
        .column(nullable("signal_outcome", TEXT))
        .column(nullable("signal_rejection_reason", TEXT))
        .column(nullable("signal_delivered_at", TIMESTAMP_TZ))
        .column(nullable("signal_delivered_by", TEXT))
        .column(nullable("signal_delivery_id", TEXT))
        .column(nullable("execution_target", TEXT))
        .primaryKey("job_id")
        .foreignKey(
            new ForeignKey(
                "fk_job_queue_job", "job_id", "scheduler_job", "job_id", OnDeleteAction.CASCADE))
        .index(
            Index.of("idx_claim_executable", "job_type", "scheduled_time", "priority", "job_id")
                .withPartialPredicate(LogicalPredicate.eq("status", "PENDING")))
        .index(
            Index.of(
                    "idx_claim_pending_priority",
                    "job_type",
                    "priority",
                    "scheduled_time",
                    "job_id")
                .withPartialPredicate(LogicalPredicate.eq("status", "PENDING")))
        .index(Index.of("idx_queue_orphan", "status", "picked_at", "picked_by"))
        .index(Index.of("idx_signal_key_status", "signal_key", "status"))
        .index(Index.of("idx_signal_timeout_status", "status", "signal_timeout"))
        .index(Index.of("idx_signal_delivery_id", "signal_delivery_id"))
        .build();
  }

  private static Table schedulerNode() {
    return Table.builder("scheduler_node")
        .column(required("node_id", TEXT))
        .column(required("heartbeat_ts", TIMESTAMP_TZ))
        .column(required("started_at", TIMESTAMP_TZ))
        .primaryKey("node_id")
        .index(Index.of("idx_node_heartbeat", "heartbeat_ts"))
        .build();
  }

  private static Table schedulerLock() {
    return Table.builder("scheduler_lock")
        .column(required("lock_name", TEXT))
        .column(required("owner_node", TEXT))
        .column(required("locked_at", TIMESTAMP_TZ))
        .column(required("expires_at", TIMESTAMP_TZ))
        .primaryKey("lock_name")
        .index(Index.of("idx_lock_expires", "expires_at"))
        .build();
  }

  private static Table schedulerResourceLimit() {
    return Table.builder("scheduler_resource_limit")
        .column(required("resource_name", TEXT))
        .column(required("max_concurrent", INT32))
        .column(required("retry_delay_ms", INT32))
        .column(nullable("description", TEXT))
        .column(required("created_at", TIMESTAMP_TZ))
        .column(required("updated_at", TIMESTAMP_TZ))
        .primaryKey("resource_name")
        .build();
  }

  private static Table schedulerRecurringJob() {
    return Table.builder("scheduler_recurring_job")
        .column(required("id", UUID))
        .column(required("priority", INT32))
        .column(required("max_retries", INT32))
        .column(required("backoff_policy", TEXT))
        .column(required("backoff_param_ms", INT32))
        .column(required("timeout_sec", INT32))
        .column(required("cron_expr", TEXT))
        .column(required("zone_id", TEXT))
        .column(required("next_fire", TIMESTAMP_TZ))
        .column(required("is_paused", BOOLEAN))
        .column(nullable("paused_at", TIMESTAMP_TZ))
        .column(required("payload", JSON))
        .column(nullable("on_success_payload", JSON))
        .column(nullable("on_failure_payload", JSON))
        .column(nullable("business_key", TEXT))
        .column(nullable("resource_name", TEXT))
        .column(nullable("execution_target", TEXT))
        .column(required("created_at", TIMESTAMP_TZ))
        .column(nullable("caller_principal", TEXT))
        .column(required("encrypted_payload", BOOLEAN))
        .column(required("misfire_policy", TEXT))
        .column(required("max_catch_up_executions", INT32))
        .column(required("overlap_policy", TEXT))
        .primaryKey("id")
        .index(Index.of("idx_rec_business_key", "business_key"))
        .build();
  }

  private static Table schedulerRecurringJobArchive() {
    return Table.builder("scheduler_recurring_job_archive")
        .column(required("id", UUID))
        .column(required("cron_expr", TEXT))
        .column(required("zone_id", TEXT))
        .column(required("payload", JSON))
        .column(nullable("on_success_payload", JSON))
        .column(nullable("on_failure_payload", JSON))
        .column(nullable("business_key", TEXT))
        .column(nullable("execution_target", TEXT))
        .column(required("created_at", TIMESTAMP_TZ))
        .column(nullable("caller_principal", TEXT))
        .column(required("archived_at", TIMESTAMP_TZ))
        .column(required("archive_reason", TEXT))
        .primaryKey("id")
        .index(Index.of("idx_archive_rec_business_key", "business_key"))
        .index(Index.of("idx_archive_rec_archived_at", "archived_at"))
        .build();
  }

  private static Table schedulerBusinessKeyReservation() {
    // fk_bk_owner_job is intentionally omitted. owner_job_id is polymorphic — reservations can be
    // owned by either scheduler_job rows (QUEUE) or scheduler_recurring_job rows (RECURRING) — so
    // a single FK is not possible. Running cancellation may retain a hold until the body ends.
    return Table.builder("scheduler_business_key_reservation")
        .column(required("business_key", TEXT))
        .column(required("owner_job_id", UUID))
        .column(required("owner_table", TEXT))
        .column(required("reserved_at", TIMESTAMP_TZ))
        .column(nullable("held_until", TIMESTAMP_TZ))
        .column(nullable("held_by_node", TEXT))
        .column(nullable("held_claim_seq", INT64))
        .primaryKey("business_key")
        .index(Index.of("idx_bk_owner", "owner_job_id"))
        .index(Index.of("idx_bk_held_until", "held_until"))
        .build();
  }

  private static Table schedulerJobTag() {
    // fk_job_tag_job is intentionally omitted. job_id is polymorphic — tags can be owned by
    // either scheduler_job rows or scheduler_recurring_job rows — so a single FK is not possible.
    return Table.builder("scheduler_job_tag")
        .column(required("job_id", UUID))
        .column(required("tag", TEXT))
        .primaryKey("job_id", "tag")
        .index(Index.of("idx_job_tag_tag_job", "tag", "job_id"))
        .build();
  }

  private static Table schedulerBatch() {
    return Table.builder("scheduler_batch")
        .column(required("batch_id", UUID))
        .column(required("total_items", INT32))
        .column(required("completed_items", INT32))
        .column(required("failed_items", INT32))
        .column(required("child_run_time_ms", INT64))
        .column(required("completion_processed", BOOLEAN))
        .column(required("version", INT32))
        .column(nullable("reducer", TEXT))
        .column(nullable("fold_claimed_at", TIMESTAMP_TZ))
        .column(nullable("partition_set_id", UUID))
        .column(nullable("generation", INT32))
        .index(Index.of("idx_batch_partition_set", "partition_set_id"))
        // progress_hook intentionally omitted: MySQL JSON vs PG TEXT type asymmetry.
        .primaryKey("batch_id")
        .foreignKey(
            new ForeignKey(
                "fk_batch_job", "batch_id", "scheduler_job", "job_id", OnDeleteAction.CASCADE))
        .build();
  }

  private static Table schedulerBatchMetrics() {
    return Table.builder("scheduler_batch_metrics")
        .column(required("batch_id", UUID))
        .column(nullable("total_duration_ms", INT64))
        .column(nullable("child_execution_ms", INT64))
        .column(nullable("overhead_ms", INT64))
        .column(required("child_count", INT32))
        .column(required("success_count", INT32))
        .column(required("failure_count", INT32))
        .column(nullable("started_at", TIMESTAMP_TZ))
        .column(nullable("completed_at", TIMESTAMP_TZ))
        .column(required("version", INT32))
        .primaryKey("batch_id")
        .foreignKey(
            new ForeignKey(
                "fk_batch_metrics_job",
                "batch_id",
                "scheduler_job",
                "job_id",
                OnDeleteAction.CASCADE))
        .build();
  }

  private static Table schedulerJobExecution() {
    return Table.builder("scheduler_job_execution")
        .column(required("id", UUID))
        .column(required("job_id", UUID))
        .column(required("attempt", INT32))
        .column(required("node_id", TEXT))
        .column(required("started_at", TIMESTAMP_TZ))
        .column(nullable("ended_at", TIMESTAMP_TZ))
        .column(nullable("claim_seq", INT64))
        .column(nullable("cancel_accepted_at", TIMESTAMP_TZ))
        .column(required("status", TEXT))
        .column(nullable("error_message", TEXT))
        .column(nullable("error_class", TEXT))
        .column(nullable("duration_ms", INT64))
        .primaryKey("id")
        .foreignKey(
            new ForeignKey(
                "fk_execution_job", "job_id", "scheduler_job", "job_id", OnDeleteAction.CASCADE))
        .index(Index.of("idx_job_execution_job", "job_id"))
        .index(Index.of("idx_job_execution_node", "node_id", "started_at"))
        .index(Index.of("idx_job_execution_status", "status", "started_at"))
        .build();
  }

  private static Table schedulerJobCompletionReceipt() {
    return Table.builder("scheduler_job_completion_receipt")
        .column(required("job_id", UUID))
        .column(required("completion_token", UUID))
        .column(required("claim_seq", INT64))
        .column(required("terminal_status", TEXT))
        .primaryKey("job_id", "completion_token")
        .foreignKey(
            new ForeignKey(
                "fk_completion_receipt_job",
                "job_id",
                "scheduler_job",
                "job_id",
                OnDeleteAction.CASCADE))
        .build();
  }

  private static Table schedulerJobLog() {
    return Table.builder("scheduler_job_log")
        .column(required("log_id", UUID))
        .column(required("job_id", UUID))
        .column(required("ts", TIMESTAMP_TZ))
        .column(required("level", TEXT))
        .column(required("message", TEXT))
        .column(required("encrypted_message", BOOLEAN))
        .column(nullable("message_key_id", TEXT))
        .column(required("encrypted_mdc", BOOLEAN))
        .column(nullable("mdc_key_id", TEXT))
        // mdc intentionally omitted: MySQL JSON vs PG TEXT type asymmetry.
        .primaryKey("log_id")
        .foreignKey(
            new ForeignKey(
                "fk_log_job", "job_id", "scheduler_job", "job_id", OnDeleteAction.CASCADE))
        .index(Index.of("idx_joblog_job_ts", "job_id", "ts"))
        .index(Index.of("idx_joblog_ts", "ts"))
        .index(Index.of("idx_joblog_message_key_id", "message_key_id"))
        .index(Index.of("idx_joblog_mdc_key_id", "mdc_key_id"))
        .build();
  }

  private static Table schedulerJobArchive() {
    // No FK on original_job_id by design — archived rows survive job-row deletion.
    return Table.builder("scheduler_job_archive")
        .column(required("archive_id", UUID))
        .column(required("original_job_id", UUID))
        .column(required("final_status", TEXT))
        .column(required("job_type", TEXT))
        .column(required("priority", INT32))
        .column(required("total_attempts", INT32))
        .column(required("max_retries", INT32))
        .column(required("backoff_policy", TEXT))
        .column(required("backoff_param_ms", INT32))
        .column(required("timeout_sec", INT32))
        .column(nullable("target_class", TEXT))
        .column(nullable("method_name", TEXT))
        .column(nullable("business_key", TEXT))
        .column(nullable("cron_expr", TEXT))
        .column(nullable("zone_id", TEXT))
        .column(required("original_scheduled_time", TIMESTAMP_TZ))
        .column(required("original_created_at", TIMESTAMP_TZ))
        .column(nullable("first_execution_time", TIMESTAMP_TZ))
        .column(nullable("completion_time", TIMESTAMP_TZ))
        .column(nullable("total_execution_time_ms", INT64))
        .column(nullable("queue_wait_ms", INT64))
        .column(required("archived_at", TIMESTAMP_TZ))
        .column(nullable("archived_by", TEXT))
        .column(nullable("archive_reason", TEXT))
        // job_result, properties, and extension_state intentionally omitted: MySQL JSON vs PG
        // TEXT type asymmetry.
        .column(nullable("result_type", TEXT))
        .column(nullable("final_error", TEXT))
        .column(nullable("payload_summary", TEXT))
        .column(nullable("depended_on", UUID))
        .column(nullable("superseded_by", UUID))
        .column(nullable("tags", TEXT))
        .primaryKey("archive_id")
        .index(Index.of("idx_archive_original_id", "original_job_id"))
        .index(Index.of("idx_archive_status", "final_status"))
        .index(Index.of("idx_archive_created_range", "original_created_at"))
        .index(Index.of("idx_archive_completed_range", "completion_time"))
        .index(Index.of("idx_archive_archived_at", "archived_at"))
        .index(Index.of("idx_archive_target_class", "target_class"))
        .index(Index.of("idx_archive_business_key", "business_key"))
        .index(Index.of("idx_archive_job_type", "job_type"))
        .index(Index.of("idx_archive_priority", "priority"))
        .build();
  }

  private static Table schedulerWorkflowCondition() {
    return Table.builder("scheduler_workflow_condition")
        .column(required("id", UUID))
        .column(required("parent_job_id", UUID))
        .column(required("child_job_id", UUID))
        .column(required("condition_type", TEXT))
        .column(nullable("condition_expression", TEXT))
        .column(required("condition_priority", INT32))
        .column(required("definition_order", INT32))
        .column(required("created_at", TIMESTAMP_TZ))
        .primaryKey("id")
        .foreignKey(
            new ForeignKey(
                "fk_workflow_parent",
                "parent_job_id",
                "scheduler_job",
                "job_id",
                OnDeleteAction.CASCADE))
        .foreignKey(
            new ForeignKey(
                "fk_workflow_child",
                "child_job_id",
                "scheduler_job",
                "job_id",
                OnDeleteAction.CASCADE))
        .index(Index.of("idx_workflow_parent", "parent_job_id"))
        .index(Index.of("idx_workflow_child", "child_job_id"))
        .index(Index.of("idx_workflow_priority", "parent_job_id", "condition_priority"))
        .index(
            Index.of(
                "idx_workflow_evaluation_order",
                "parent_job_id",
                "condition_priority",
                "definition_order"))
        .build();
  }

  private static Table schedulerResourceWaiter() {
    return Table.builder("scheduler_resource_waiter")
        .column(required("job_id", UUID))
        .column(required("resource_name", TEXT))
        .column(required("priority", INT32))
        .column(required("wait_since", TIMESTAMP_TZ))
        .column(required("lease_until", TIMESTAMP_TZ))
        .primaryKey("job_id")
        .index(
            Index.of(
                "idx_resource_waiter_order", "resource_name", "priority", "wait_since", "job_id"))
        .build();
  }

  private static Table schedulerResourcePermit() {
    return Table.builder("scheduler_resource_permit")
        .column(required("id", UUID))
        .column(required("resource_name", TEXT))
        .column(required("job_id", UUID))
        .column(required("node_id", TEXT))
        .column(required("acquired_at", TIMESTAMP_TZ))
        .primaryKey("id")
        .foreignKey(
            new ForeignKey(
                "fk_resource_permit_job",
                "job_id",
                "scheduler_job",
                "job_id",
                OnDeleteAction.CASCADE))
        .index(Index.of("idx_resource_permit_resource", "resource_name"))
        .index(Index.of("idx_resource_permit_job", "job_id"))
        .build();
  }

  private static Table schedulerJobProperties() {
    return Table.builder("scheduler_job_properties")
        .column(required("job_id", UUID))
        .column(required("property_key", TEXT))
        .column(nullable("value", TEXT))
        .primaryKey("job_id", "property_key")
        .foreignKey(
            new ForeignKey(
                "fk_job_properties_job",
                "job_id",
                "scheduler_job",
                "job_id",
                OnDeleteAction.CASCADE))
        .index(Index.of("idx_property_kv", "property_key", "value"))
        .build();
  }

  private static Table schedulerJobExtensionState() {
    return Table.builder("scheduler_job_extension_state")
        .column(required("job_id", UUID))
        .column(required("namespace", TEXT))
        .column(required("state", TEXT))
        .column(required("encrypted_state", BOOLEAN))
        .column(nullable("encryption_key_id", TEXT))
        .column(required("version", INT32))
        .column(required("updated_at", TIMESTAMP_TZ))
        .primaryKey("job_id", "namespace")
        .foreignKey(
            new ForeignKey(
                "fk_job_extension_state_job",
                "job_id",
                "scheduler_job",
                "job_id",
                OnDeleteAction.CASCADE))
        .index(Index.of("idx_extension_state_key_id", "encryption_key_id"))
        .build();
  }

  private static List<DeprecatedArtifact> deprecatedArtifacts() {
    List<DeprecatedArtifact> artifacts = new ArrayList<>(v005Drops());
    artifacts.addAll(v009Drops());
    return List.copyOf(artifacts);
  }

  /**
   * Artifacts removed by migration V009. {@code scheduler_node.node_info} was never written by any
   * store.
   */
  private static List<DeprecatedArtifact> v009Drops() {
    return List.of(new DroppedColumn("scheduler_node", "node_info", 9));
  }

  /**
   * Artifacts removed in catalog revision 5. Any conforming store at catalog revision ≥ 5 must NOT
   * carry these — a presence-only check would silently pass an upgrade that left obsolete
   * columns/indexes behind.
   */
  private static List<DeprecatedArtifact> v005Drops() {
    return List.of(
        new DroppedTable("scheduler_dlq_alerts", 5),
        // scheduler_job hot columns moved to scheduler_job_queue
        new DroppedColumn("scheduler_job", "status", 5),
        new DroppedColumn("scheduler_job", "paused_from_status", 5),
        new DroppedColumn("scheduler_job", "scheduled_time", 5),
        new DroppedColumn("scheduler_job", "attempts", 5),
        new DroppedColumn("scheduler_job", "picked_by", 5),
        new DroppedColumn("scheduler_job", "picked_at", 5),
        new DroppedColumn("scheduler_job", "last_error", 5),
        new DroppedColumn("scheduler_job", "updated_at", 5),
        new DroppedColumn("scheduler_job", "version", 5),
        // active_business_key column dropped (MySQL had it as a generated column; PG never did,
        // but listing here is harmless — the deprecated check is "must not exist anywhere").
        new DroppedColumn("scheduler_job", "active_business_key", 5),
        // hot-path indexes obsoleted by the split
        new DroppedIndex("scheduler_job", "idx_job_poll_composite", 5),
        new DroppedIndex("scheduler_job", "idx_job_claim_cover", 5),
        new DroppedIndex("scheduler_job", "idx_recurring_due", 5),
        new DroppedIndex("scheduler_job", "idx_job_recurring_composite", 5),
        new DroppedIndex("scheduler_job", "idx_job_due", 5),
        new DroppedIndex("scheduler_job", "idx_job_priority_due", 5),
        new DroppedIndex("scheduler_job", "idx_job_picked_by", 5),
        new DroppedIndex("scheduler_job", "idx_job_updated_at", 5),
        new DroppedIndex("scheduler_job", "idx_job_type", 5),
        new DroppedIndex("scheduler_job", "uk_active_business_key", 5),
        new DroppedIndex("scheduler_job", "idx_job_recurring_master_id", 32));
  }

  private static Table schedulerPartitionSet() {
    return Table.builder("scheduler_partition_set")
        .column(required("set_id", UUID))
        .column(required("set_key", TEXT))
        .column(required("name", TEXT))
        .column(required("partition_count", INT32))
        .column(required("latest_generation", INT32))
        .column(required("latest_batch_id", UUID))
        .column(required("sealed_generation", INT32))
        .column(required("generation_started_at", TIMESTAMP_TZ))
        .column(nullable("owner_principal", TEXT))
        .column(required("version", INT32))
        .column(required("created_at", TIMESTAMP_TZ))
        .column(required("updated_at", TIMESTAMP_TZ))
        .primaryKey("set_id")
        .index(Index.unique("uq_partition_set_key", "set_key"))
        .build();
  }

  private static Table schedulerPartition() {
    return Table.builder("scheduler_partition")
        .column(required("set_id", UUID))
        .column(required("partition_index", INT32))
        .column(required("range_from", INT64))
        .column(required("range_to", INT64))
        .column(required("generation", INT32))
        .column(required("child_job_id", UUID))
        .column(nullable("outcome", TEXT))
        .column(nullable("last_error", TEXT))
        .column(nullable("checkpoint_json", TEXT))
        .primaryKey("set_id", "partition_index")
        .foreignKey(
            new ForeignKey(
                "fk_partition_set",
                "set_id",
                "scheduler_partition_set",
                "set_id",
                OnDeleteAction.CASCADE))
        .index(Index.of("idx_partition_child", "child_job_id"))
        .build();
  }
}
