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
package run.ratchet.store.mongodb;

/**
 * BSON field names used in Mongo filter, update, and projection expressions.
 *
 * <p>{@link DocumentMapper} keeps its own hardcoded literals because it is the single entity ↔ BSON
 * mapping authority. Everything else (operation classes, index initializer) references these
 * constants so a rename touches one file instead of eight.
 */
final class MongoFieldNames {
  // Document identifier (MongoDB convention).
  static final String ID = "_id";
  // Job core lifecycle
  static final String STATUS = "status";
  static final String PAUSED_FROM_STATUS = "paused_from_status";
  static final String JOB_TYPE = "job_type";
  static final String PRIORITY = "priority";
  static final String ATTEMPTS = "attempts";
  static final String MAX_RETRIES = "max_retries";
  static final String EXECUTION_TARGET = "execution_target";
  static final String LAST_ERROR = "last_error";
  static final String CRASH_COUNT = "crash_count";
  static final String TARGET_MISSING_SINCE = "target_missing_since";
  static final String CANCELED_CLAIM_SEQ = "canceled_claim_seq";
  static final String COMPLETION_TOKEN = "completion_token";
  static final String COMPLETION_PROOF_FENCE = "completion_proof_fence";
  static final String TERMINAL_STATUS = "terminal_status";
  static final String CLAIM_SEQ = "claim_seq";
  static final String AUDIT_START_FENCE = "audit_start_fence";
  static final String VERSION = "version";
  static final String CREATED_AT = "created_at";
  static final String CALLER_PRINCIPAL = "caller_principal";
  static final String UPDATED_AT = "updated_at";
  static final String TERMINATED_AT = "terminated_at";
  // Scheduling
  static final String SCHEDULED_TIME = "scheduled_time";
  static final String NEXT_FIRE = "next_fire";
  static final String PICKED_BY = "picked_by";
  static final String PICKED_AT = "picked_at";
  // Keys
  static final String BUSINESS_KEY = "business_key";
  static final String IDEMPOTENCY_KEY = "idempotency_key";
  static final String OWNER_JOB_ID = "owner_job_id";
  static final String OWNER_TABLE = "owner_table";
  static final String RESERVED_AT = "reserved_at";
  static final String HELD_UNTIL = "held_until";
  static final String HELD_BY_NODE = "held_by_node";
  static final String HELD_CLAIM_SEQ = "held_claim_seq";
  // Workflow linkage
  static final String DEPENDS_ON = "depends_on";
  static final String TAGS = "tags";
  static final String TARGET_CLASS = "target_class";
  static final String FINAL_STATUS = "final_status";
  // Execution timing + results
  static final String EXECUTION_START_TIME = "execution_start_time";
  static final String EXECUTION_END_TIME = "execution_end_time";
  static final String EXECUTION_DURATION_MS = "execution_duration_ms";
  static final String QUEUE_WAIT_MS = "queue_wait_ms";
  static final String JOB_RESULT = "job_result";
  static final String RESULT_TYPE = "result_type";
  // Batch
  static final String TOTAL_ITEMS = "total_items";
  static final String COMPLETED_ITEMS = "completed_items";
  static final String FAILED_ITEMS = "failed_items";
  static final String COMPLETION_PROCESSED = "completion_processed";
  // Batch metrics
  static final String TOTAL_DURATION_MS = "total_duration_ms";
  static final String CHILD_EXECUTION_MS = "child_execution_ms";
  static final String OVERHEAD_MS = "overhead_ms";
  static final String CHILD_COUNT = "child_count";
  static final String SUCCESS_COUNT = "success_count";
  static final String STARTED_AT = "started_at";
  static final String COMPLETED_AT = "completed_at";
  // Job execution attempt
  static final String ENDED_AT = "ended_at";
  static final String CANCEL_ACCEPTED_AT = "cancel_accepted_at";
  static final String DURATION_MS = "duration_ms";
  static final String ERROR_MESSAGE = "error_message";
  static final String JOB_ID = "job_id";
  static final String ATTEMPT = "attempt";
  // Extension properties / state
  static final String PROPERTY_KEY = "property_key";
  static final String VALUE = "value";
  static final String NAMESPACE = "namespace";
  static final String STATE = "state";
  static final String ENCRYPTED_STATE = "encrypted_state";
  static final String ENCRYPTION_KEY_ID = "encryption_key_id";
  // Job log
  static final String TS = "ts";
  // Archive
  static final String ARCHIVED_AT = "archived_at";
  static final String ORIGINAL_JOB_ID = "original_job_id";
  static final String ORIGINAL_CREATED_AT = "original_created_at";
  static final String ORIGINAL_SCHEDULED_TIME = "original_scheduled_time";
  static final String COMPLETION_TIME = "completion_time";
  static final String METHOD_NAME = "method_name";
  static final String SUPERSEDED_BY = "superseded_by";
  // Node
  static final String HEARTBEAT_TS = "heartbeat_ts";
  static final String NODE_ID = "node_id";
  // Distributed lock
  static final String OWNER_NODE = "owner_node";
  static final String LOCKED_AT = "locked_at";
  static final String EXPIRES_AT = "expires_at";
  // Workflow condition
  static final String PARENT_JOB_ID = "parent_job_id";
  static final String CHILD_JOB_ID = "child_job_id";
  static final String CONDITION_TYPE = "condition_type";
  static final String CONDITION_PRIORITY = "condition_priority";
  static final String DEFINITION_ORDER = "definition_order";
  // Observability
  static final String TRACE_CONTEXT = "trace_context";
  // Resource permit / limit
  static final String RESOURCE_NAME = "resource_name";
  static final String ACTIVE_COUNT = "active_count";
  static final String MAX_CONCURRENT = "max_concurrent";
  static final String RETRY_DELAY_MS = "retry_delay_ms";
  static final String DESCRIPTION = "description";
  // Recurring-master fields
  static final String CRON_EXPR = "cron_expr";
  static final String ZONE_ID = "zone_id";
  static final String IS_PAUSED = "is_paused";
  static final String PAUSED_AT = "paused_at";
  static final String PAYLOAD = "payload";
  static final String ON_SUCCESS_PAYLOAD = "on_success_payload";
  static final String ON_FAILURE_PAYLOAD = "on_failure_payload";
  static final String RECURRING_MASTER_ID = "recurring_master_id";
  static final String ARCHIVE_REASON = "archive_reason";
  static final String CLAIM_TOKEN = "claim_token";
  static final String CLAIM_EXPIRES_AT = "claim_expires_at";
  static final String PRIORITY_FIELD = "priority";
  static final String MAX_RETRIES_FIELD = "max_retries";
  static final String BACKOFF_POLICY = "backoff_policy";
  static final String BACKOFF_PARAM_MS = "backoff_param_ms";
  static final String TIMEOUT_SEC = "timeout_sec";
  static final String MISFIRE_POLICY = "misfire_policy";
  static final String MAX_CATCH_UP_EXECUTIONS = "max_catch_up_executions";
  static final String OVERLAP_POLICY = "overlap_policy";

  // Signal-waiting jobs
  static final String SIGNAL_KEY = "signal_key";
  static final String SIGNAL_TIMEOUT = "signal_timeout";
  static final String SIGNAL_PAYLOAD = "signal_payload";
  static final String SIGNAL_PAYLOAD_TYPE = "signal_payload_type";
  static final String SIGNAL_OUTCOME = "signal_outcome";
  static final String SIGNAL_REJECTION_REASON = "signal_rejection_reason";
  static final String SIGNAL_DELIVERED_AT = "signal_delivered_at";
  static final String SIGNAL_DELIVERED_BY = "signal_delivered_by";
  static final String SIGNAL_DELIVERY_ID = "signal_delivery_id";

  // Resource waiter serialization and original order.
  static final String GENERATION = "generation";
  static final String WAIT_SINCE = "wait_since";
  static final String LEASE_UNTIL = "lease_until";

  private MongoFieldNames() {}
}
