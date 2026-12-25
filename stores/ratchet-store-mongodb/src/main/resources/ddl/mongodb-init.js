// MongoDB initialization script for Ratchet scheduler.
// Stop Ratchet writers, then run: mongosh <database> --file mongodb-init.js
// A populated installation without a completed ledger needs the store's data backfill.
const migration = { _id: "permanent-idempotency-v1" };
if (!db.scheduler_store_migration.findOne(migration)) {
  const hasSchedulerData = db.getCollectionNames()
    .some(name => name.startsWith("scheduler_") && db.getCollection(name).findOne({}, { _id: 1 }));
  if (hasSchedulerData) {
    throw new Error("Populated Ratchet database requires the permanent-idempotency-v1 data migration. Run the Ratchet store initializer before using validate-only startup.");
  }
}

const tagMigration = { _id: "normalize-job-tags-v1" };
if (!db.scheduler_store_migration.findOne(tagMigration)) {
  const hasTags = ["scheduler_job", "scheduler_recurring_job"]
    .some(name => db.getCollection(name).findOne({ "tags.0": { $exists: true } }, { _id: 1 }));
  if (hasTags) {
    throw new Error("Populated Ratchet database requires the normalize-job-tags-v1 data migration. Run the Ratchet store initializer before using validate-only startup.");
  }
}

const stripTagMigration = { _id: "normalize-job-tags-v2" };
if (!db.scheduler_store_migration.findOne(stripTagMigration)) {
  const hasLiveTags = ["scheduler_job", "scheduler_recurring_job"]
    .some(name => db.getCollection(name).findOne(
      { $or: [{ tags: { $exists: true, $ne: [] } }, { ratchet_tag_migration_v2_original: { $exists: true } }] },
      { _id: 1 }
    ));
  if (hasLiveTags) {
    throw new Error("Populated Ratchet database requires the normalize-job-tags-v2 data migration. Run the Ratchet store initializer before using validate-only startup.");
  }
}

// ── scheduler_job ────────────────────────────────────────────────────────────
db.scheduler_job.createIndex(
  { status: 1, priority: -1, scheduled_time: 1 },
  { name: "idx_job_poll_composite" }
);
db.scheduler_job.createIndex(
  { status: 1, job_type: 1, priority: -1, scheduled_time: 1, _id: 1 },
  { name: "idx_job_claim_exec" }
);
db.scheduler_job.createIndex(
  { idempotency_key: 1 },
  { name: "idx_job_idempotency_key", unique: true }
);
db.scheduler_job.createIndex(
  { business_key: 1 },
  {
    name: "idx_job_active_business_key",
    unique: true,
    partialFilterExpression: {
      status: { $in: ["PENDING", "RUNNING", "PAUSED", "WAITING"] },
      business_key: { $type: "string" }
    }
  }
);
db.scheduler_job.createIndex(
  { recurring_master_id: 1, status: 1 },
  { name: "idx_job_recurring_master_status" }
);
db.scheduler_job.createIndex({ tags: 1 }, { name: "idx_job_tags" });
db.scheduler_job.createIndex({ picked_by: 1 }, { name: "idx_job_picked_by" });
// Replace the legacy single-field dependency index while keeping its public name.
db.scheduler_job.getIndexes().filter(i => i.name === "idx_job_depends_on" &&
    JSON.stringify(i.key) !== JSON.stringify({depends_on: 1, _id: 1}))
    .forEach(i => db.scheduler_job.dropIndex(i.name));
db.scheduler_job.createIndex({ depends_on: 1, _id: 1 }, { name: "idx_job_depends_on" });
db.scheduler_job.createIndex({ target_class: 1 }, { name: "idx_job_target_class" });
db.scheduler_job.createIndex({ method_name: 1 }, { name: "idx_job_method_name" });
db.scheduler_job.createIndex({ created_at: 1 }, { name: "idx_job_created_at" });
db.scheduler_job.createIndex({ updated_at: 1 }, { name: "idx_job_updated_at" });
db.scheduler_job.createIndex({ terminated_at: 1 }, { name: "idx_job_terminated_at" });
db.scheduler_job.createIndex({ job_type: 1 }, { name: "idx_job_type" });
db.scheduler_job.createIndex({ superseded_by: 1 }, { name: "idx_job_superseded_by" });

// ── scheduler_business_key_reservation ───────────────────────────────────────
// _id is the business key and supplies the global unique constraint across queue jobs and
// recurring masters. owner_job_id is indexed for terminal/cancel cleanup.
db.scheduler_business_key_reservation.createIndex(
  { owner_job_id: 1 },
  { name: "idx_bk_owner" }
);
db.scheduler_business_key_reservation.createIndex(
  { held_until: 1 },
  { name: "idx_bk_held_until", partialFilterExpression: { held_until: { $exists: true } } }
);

// Dashboard query indexes
db.scheduler_job.createIndex(
  { "trace_context.traceparent": 1 },
  { name: "idx_job_traceparent" }
);
db.scheduler_job.createIndex(
  { caller_principal: 1, created_at: 1 },
  { name: "idx_job_principal_created" }
);
db.scheduler_job.createIndex(
  { status: 1, created_at: -1 },
  { name: "idx_job_status_created" }
);

db.scheduler_job.createIndex(
  { signal_key: 1, status: 1 },
  { name: "idx_signal_key_status" }
);
db.scheduler_job.createIndex(
  { status: 1, signal_timeout: 1 },
  { name: "idx_signal_timeout_status" }
);
db.scheduler_job.createIndex({ signal_delivery_id: 1 }, { name: "idx_signal_delivery_id" });

// ── scheduler_recurring_job ──────────────────────────────────────────────────
db.scheduler_recurring_job.createIndex(
  { is_paused: 1, next_fire: 1 },
  { name: "idx_rec_claim" }
);
db.scheduler_recurring_job.createIndex(
  { business_key: 1 },
  {
    name: "uk_rec_business_key",
    unique: true,
    partialFilterExpression: { business_key: { $type: "string" } }
  }
);
db.scheduler_recurring_job.createIndex({ target_class: 1 }, { name: "idx_rec_target_class" });

// ── scheduler_recurring_job_archive ──────────────────────────────────────────
db.scheduler_recurring_job_archive.createIndex(
  { business_key: 1 },
  { name: "idx_archive_rec_business_key" }
);
db.scheduler_recurring_job_archive.createIndex(
  { archived_at: 1 },
  { name: "idx_archive_rec_archived_at" }
);

// ── scheduler_batch ──────────────────────────────────────────────────────────
// Replace the single-field index of versions before 0.7.0 while keeping its name.
if (db.getCollectionNames().includes("scheduler_batch")) {
  db.scheduler_batch.getIndexes().filter(i => i.name === "idx_batch_completion_processed" &&
      JSON.stringify(i.key) !== JSON.stringify({completion_processed: 1, _id: 1}))
      .forEach(i => db.scheduler_batch.dropIndex(i.name));
}
db.scheduler_batch.createIndex(
  { completion_processed: 1, _id: 1 },
  { name: "idx_batch_completion_processed" }
);

// ── scheduler_job_execution ──────────────────────────────────────────────────
db.scheduler_job_execution.createIndex({ job_id: 1 }, { name: "idx_execution_job_id" });
db.scheduler_job_execution.createIndex(
  { job_id: 1, claim_seq: 1 },
  {
    name: "uq_execution_job_claim",
    unique: true,
    partialFilterExpression: { claim_seq: { $gt: NumberInt(0) } }
  }
);
db.scheduler_job_execution.createIndex(
  { status: 1, cancel_accepted_at: 1 },
  {
    name: "idx_execution_cancel_accepted",
    partialFilterExpression: { cancel_accepted_at: { $type: "date" } }
  }
);
db.scheduler_job_execution.createIndex(
  { status: 1, started_at: 1 },
  { name: "idx_execution_status_started" }
);
db.scheduler_job_execution.createIndex(
  { node_id: 1, started_at: 1 },
  { name: "idx_execution_node_started" }
);

// ── scheduler_job_log ────────────────────────────────────────────────────────
db.scheduler_job_log.createIndex({ job_id: 1, ts: 1 }, { name: "idx_log_job_ts" });
db.scheduler_job_log.createIndex({ ts: 1 }, { name: "idx_log_ts" });
db.scheduler_job_log.createIndex({ message_key_id: 1 }, { name: "idx_joblog_message_key_id" });
db.scheduler_job_log.createIndex({ mdc_key_id: 1 }, { name: "idx_joblog_mdc_key_id" });

// ── scheduler_job_archive ────────────────────────────────────────────────────
db.scheduler_job_archive.createIndex({ original_job_id: 1 }, { name: "idx_archive_original_job_id" });
db.scheduler_job_archive.createIndex({ final_status: 1 }, { name: "idx_archive_final_status" });
db.scheduler_job_archive.createIndex({ archived_at: 1 }, { name: "idx_archive_archived_at" });
db.scheduler_job_archive.createIndex({ target_class: 1 }, { name: "idx_archive_target_class" });
db.scheduler_job_archive.createIndex({ business_key: 1 }, { name: "idx_archive_business_key" });
db.scheduler_job_archive.createIndex({ original_created_at: 1 }, { name: "idx_archive_original_created_at" });
db.scheduler_job_archive.createIndex({ completion_time: 1 }, { name: "idx_archive_completion_time" });
db.scheduler_job_archive.createIndex({ job_type: 1 }, { name: "idx_archive_job_type" });
db.scheduler_job_archive.createIndex({ priority: 1 }, { name: "idx_archive_priority" });

// ── scheduler_lock (TTL-based distributed locks) ─────────────────────────────
db.scheduler_lock.createIndex(
  { expires_at: 1 },
  { name: "idx_lock_ttl", expireAfterSeconds: 0 }
);

// ── scheduler_node ───────────────────────────────────────────────────────────
db.scheduler_node.createIndex({ heartbeat_ts: 1 }, { name: "idx_node_heartbeat" });

// ── scheduler_workflow_condition ──────────────────────────────────────────────
db.scheduler_workflow_condition.createIndex(
  { parent_job_id: 1, condition_priority: 1 },
  { name: "idx_wfc_parent_priority" }
);
db.scheduler_workflow_condition.createIndex(
  { parent_job_id: 1, condition_priority: 1, definition_order: 1 },
  { name: "idx_wfc_evaluation_order" }
);
db.scheduler_workflow_condition.createIndex({ child_job_id: 1 }, { name: "idx_wfc_child" });

// ── scheduler_resource_permit ────────────────────────────────────────────────
db.scheduler_resource_permit.createIndex({ resource_name: 1 }, { name: "idx_permit_resource" });
db.scheduler_resource_permit.createIndex({ job_id: 1 }, { name: "idx_permit_job_id" });
db.scheduler_resource_permit.createIndex({ node_id: 1 }, { name: "idx_permit_node_id" });

db.scheduler_job_completion_receipt.createIndex(
    {job_id: 1, completion_token: 1}, {name: "uq_job_completion_receipt", unique: true});

// Durable terminal event recovery, ordered by creation time and event id.
db.scheduler_event_outbox.createIndex(
    {created_at: 1, _id: 1}, {name: "idx_event_outbox_created"});

db.scheduler_partition_set.createIndex({set_key: 1}, {name: "uq_partition_set_key", unique: true});
db.scheduler_partition.createIndex({set_id: 1, partition_index: 1}, {name: "uq_partition_index", unique: true});
db.scheduler_partition.createIndex({child_job_id: 1}, {name: "idx_partition_child"});
db.scheduler_batch.createIndex({partition_set_id: 1}, {name: "idx_batch_partition_set"});

// scheduler_resource_waiter: original wait order, with leases checked by the store.
db.scheduler_resource_waiter.createIndex(
  { resource_name: 1, priority: -1, wait_since: 1, _id: 1 },
  { name: "idx_resource_waiter_order" }
);

// Job properties and extension state use compound keys for upserts.
db.scheduler_job_properties.createIndex(
  { job_id: 1, property_key: 1 }, { name: "uk_job_property", unique: true }
);
db.scheduler_job_properties.createIndex(
  { property_key: 1, value: 1 }, { name: "idx_property_kv" }
);
db.scheduler_job_extension_state.createIndex(
  { job_id: 1, namespace: 1 }, { name: "uk_job_extension_namespace", unique: true }
);
db.scheduler_job_extension_state.createIndex(
  { encryption_key_id: 1 }, { name: "idx_extension_state_key_id" }
);

// On an empty database the idempotency backfill has no rows to copy.
db.scheduler_store_migration.updateOne(
  migration, { $setOnInsert: { completed_at: new Date() } }, { upsert: true }
);
db.scheduler_store_migration.updateOne(
  tagMigration, { $setOnInsert: { completed_at: new Date() } }, { upsert: true }
);
db.scheduler_store_migration.updateOne(
  stripTagMigration, { $setOnInsert: { completed_at: new Date(), originals_removed: true } }, { upsert: true }
);
print("Ratchet MongoDB initialization complete.");
