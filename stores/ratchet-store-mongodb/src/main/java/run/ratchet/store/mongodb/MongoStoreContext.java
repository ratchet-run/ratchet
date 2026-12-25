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

import static com.mongodb.client.model.Filters.eq;
import static com.mongodb.client.model.Filters.exists;
import static com.mongodb.client.model.Filters.expr;
import static com.mongodb.client.model.Filters.in;
import static com.mongodb.client.model.Filters.or;
import static run.ratchet.store.mongodb.MongoFieldNames.JOB_ID;
import static run.ratchet.store.mongodb.MongoFieldNames.PAUSED_FROM_STATUS;

import com.mongodb.MongoException;
import com.mongodb.ReadPreference;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Supplier;
import org.bson.Document;
import org.bson.conversions.Bson;
import run.ratchet.api.JobStatus;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.store.ConstraintDetector;
import run.ratchet.store.context.AbstractStoreContext;

/**
 * Shared context passed into every Mongo operation class.
 *
 * <p>Owns the {@link MongoDatabase} handle and collection accessors on top of the shared {@link
 * AbstractStoreContext} scaffolding. Mongo adds a translation branch for non-transient {@link
 * MongoException}s via {@link #additionalTranslation}.
 */
final class MongoStoreContext extends AbstractStoreContext {

  /**
   * Transactions otherwise inherit the client's read preference, but the driver rejects reads in a
   * transaction unless it is primary.
   */
  static final TransactionOptions TRANSACTION_OPTIONS =
      TransactionOptions.builder().readPreference(ReadPreference.primary()).build();

  static final List<String> EXECUTABLE_JOB_TYPES =
      List.of("SINGLE", "BATCH_CHILD", "CHAIN_STEP", "WORKFLOW_BRANCH");
  static final List<String> ACTIVE_STATUSES = List.of("PENDING", "RUNNING", "PAUSED", "WAITING");
  static final List<String> TERMINAL_STATUSES =
      Arrays.stream(JobStatus.values()).filter(JobStatus::isTerminal).map(Enum::name).toList();
  private static final List<String> JOB_STATUSES =
      Arrays.stream(JobStatus.values()).map(Enum::name).toList();

  /** Job documents predating a counter read as zero in DocumentMapper. */
  static Bson matchesCounter(String field, int expected) {
    return expected == 0 ? or(eq(field, 0), exists(field, false)) : eq(field, expected);
  }

  /** The status that a resume restores: the paused-from status, or PENDING if there is none. */
  static Document resumedStatus() {
    return new Document("$ifNull", List.of("$" + PAUSED_FROM_STATUS, "PENDING"));
  }

  /**
   * Matches a paused job whose resumed status this version knows. A newer version can pause a job
   * from a status that this one does not have, and a resume must not write that status. The type
   * check keeps out a BSON symbol, which {@code $in} compares like a string.
   */
  static Bson resumable() {
    return expr(
        new Document(
            "$and",
            List.of(
                new Document("$eq", List.of(new Document("$type", resumedStatus()), "string")),
                new Document("$in", List.of(resumedStatus(), JOB_STATUSES)))));
  }

  /** Whether a resume can restore this stored paused-from status. */
  static boolean resumable(Object pausedFromStatus) {
    return pausedFromStatus == null
        || pausedFromStatus instanceof String status && JOB_STATUSES.contains(status);
  }

  final MongoClaimRecovery claimRecovery = new MongoClaimRecovery(this);
  private final Supplier<ClientSession> sessions;
  private final MongoDatabase database;
  private final MongoConstraintDetector constraintDetector = new MongoConstraintDetector();

  MongoStoreContext(MongoClient client, MongoDatabase database) {
    this(client::startSession, database, noopMetricsCollector(), 15);
  }

  MongoStoreContext(MongoClient client, MongoDatabase database, int priorityBoostIntervalMinutes) {
    this(client::startSession, database, noopMetricsCollector(), priorityBoostIntervalMinutes);
  }

  MongoStoreContext(
      MongoClient client,
      MongoDatabase database,
      MetricsCollector metricsCollector,
      int priorityBoostIntervalMinutes) {
    this(client::startSession, database, metricsCollector, priorityBoostIntervalMinutes);
  }

  MongoStoreContext(
      Supplier<ClientSession> sessions,
      MongoDatabase database,
      MetricsCollector metricsCollector,
      int priorityBoostIntervalMinutes) {
    super(metricsCollector, priorityBoostIntervalMinutes);
    this.sessions = Objects.requireNonNull(sessions, "sessions");
    this.database = Objects.requireNonNull(database, "database");
  }

  /**
   * Start a new session bound to this context's client. Caller is responsible for closing the
   * session (try-with-resources). Used by compound operations that need multi-document atomicity
   * via {@link ClientSession#withTransaction(com.mongodb.client.TransactionBody)}.
   *
   * <p>Requires the MongoDB deployment to be a replica set or sharded cluster; standalone mongod
   * does not support sessions.
   */
  ClientSession startSession() {
    return sessions.get();
  }

  MongoDatabase database() {
    return database;
  }

  @Override
  protected String dialectMetric() {
    return "mongodb";
  }

  @Override
  protected String dialectLabel() {
    return "MongoDB";
  }

  @Override
  public ConstraintDetector constraintDetector() {
    return constraintDetector;
  }

  @Override
  protected RuntimeException additionalTranslation(String operation, RuntimeException e) {
    if (containsMongoException(e)) {
      return new IllegalStateException("MongoDB store failure during " + operation, e);
    }
    return e;
  }

  private static boolean containsMongoException(Throwable throwable) {
    Throwable current = throwable;
    while (current != null) {
      if (current instanceof MongoException) {
        return true;
      }
      current = current.getCause();
    }
    return false;
  }

  WriteConcern claimWriteConcern() {
    return jobs().getWriteConcern().withW("majority");
  }

  MongoCollection<Document> eventOutbox() {
    return database.getCollection("scheduler_event_outbox");
  }

  MongoCollection<Document> completionReceipts() {
    return database.getCollection("scheduler_job_completion_receipt");
  }

  void deleteCompletionReceipts(ClientSession session, List<UUID> jobIds) {
    if (!jobIds.isEmpty()) completionReceipts().deleteMany(session, in(JOB_ID, jobIds));
  }

  MongoCollection<Document> jobs() {
    return database.getCollection("scheduler_job");
  }

  MongoCollection<Document> batches() {
    return database.getCollection("scheduler_batch");
  }

  MongoCollection<Document> batchMetrics() {
    return database.getCollection("scheduler_batch_metrics");
  }

  MongoCollection<Document> executions() {
    return database.getCollection("scheduler_job_execution");
  }

  MongoCollection<Document> jobLogs() {
    return database.getCollection("scheduler_job_log");
  }

  MongoCollection<Document> archives() {
    return database.getCollection("scheduler_job_archive");
  }

  MongoCollection<Document> locks() {
    return database.getCollection("scheduler_lock");
  }

  MongoCollection<Document> nodes() {
    return database.getCollection("scheduler_node");
  }

  MongoCollection<Document> workflowConditions() {
    return database.getCollection("scheduler_workflow_condition");
  }

  MongoCollection<Document> resourceLimits() {
    return database.getCollection("scheduler_resource_limit");
  }

  MongoCollection<Document> resourceWaiters() {
    return database.getCollection("scheduler_resource_waiter");
  }

  MongoCollection<Document> resourcePermits() {
    return database.getCollection("scheduler_resource_permit");
  }

  MongoCollection<Document> recurringJobs() {
    return database.getCollection("scheduler_recurring_job");
  }

  MongoCollection<Document> businessKeyReservations() {
    return database.getCollection("scheduler_business_key_reservation");
  }

  MongoCollection<Document> recurringJobArchive() {
    return database.getCollection("scheduler_recurring_job_archive");
  }

  MongoCollection<Document> jobProperties() {
    return database.getCollection("scheduler_job_properties");
  }

  MongoCollection<Document> jobExtensionState() {
    return database.getCollection("scheduler_job_extension_state");
  }
}
