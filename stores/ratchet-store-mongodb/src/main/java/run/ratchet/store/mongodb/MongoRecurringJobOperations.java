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

import static com.mongodb.client.model.Filters.and;
import static com.mongodb.client.model.Filters.eq;
import static com.mongodb.client.model.Filters.in;
import static com.mongodb.client.model.Filters.lt;
import static com.mongodb.client.model.Filters.lte;
import static com.mongodb.client.model.Filters.ne;
import static com.mongodb.client.model.Filters.nin;
import static com.mongodb.client.model.Filters.nor;
import static com.mongodb.client.model.Projections.include;
import static com.mongodb.client.model.Updates.combine;
import static com.mongodb.client.model.Updates.set;
import static run.ratchet.store.mongodb.MongoFieldNames.ARCHIVED_AT;
import static run.ratchet.store.mongodb.MongoFieldNames.ARCHIVE_REASON;
import static run.ratchet.store.mongodb.MongoFieldNames.BACKOFF_PARAM_MS;
import static run.ratchet.store.mongodb.MongoFieldNames.BACKOFF_POLICY;
import static run.ratchet.store.mongodb.MongoFieldNames.BUSINESS_KEY;
import static run.ratchet.store.mongodb.MongoFieldNames.CALLER_PRINCIPAL;
import static run.ratchet.store.mongodb.MongoFieldNames.CLAIM_EXPIRES_AT;
import static run.ratchet.store.mongodb.MongoFieldNames.CLAIM_TOKEN;
import static run.ratchet.store.mongodb.MongoFieldNames.CREATED_AT;
import static run.ratchet.store.mongodb.MongoFieldNames.CRON_EXPR;
import static run.ratchet.store.mongodb.MongoFieldNames.EXECUTION_TARGET;
import static run.ratchet.store.mongodb.MongoFieldNames.ID;
import static run.ratchet.store.mongodb.MongoFieldNames.IS_PAUSED;
import static run.ratchet.store.mongodb.MongoFieldNames.MAX_CATCH_UP_EXECUTIONS;
import static run.ratchet.store.mongodb.MongoFieldNames.MAX_RETRIES_FIELD;
import static run.ratchet.store.mongodb.MongoFieldNames.MISFIRE_POLICY;
import static run.ratchet.store.mongodb.MongoFieldNames.NEXT_FIRE;
import static run.ratchet.store.mongodb.MongoFieldNames.ON_FAILURE_PAYLOAD;
import static run.ratchet.store.mongodb.MongoFieldNames.ON_SUCCESS_PAYLOAD;
import static run.ratchet.store.mongodb.MongoFieldNames.OVERLAP_POLICY;
import static run.ratchet.store.mongodb.MongoFieldNames.PAUSED_AT;
import static run.ratchet.store.mongodb.MongoFieldNames.PAYLOAD;
import static run.ratchet.store.mongodb.MongoFieldNames.PRIORITY_FIELD;
import static run.ratchet.store.mongodb.MongoFieldNames.RECURRING_MASTER_ID;
import static run.ratchet.store.mongodb.MongoFieldNames.RESOURCE_NAME;
import static run.ratchet.store.mongodb.MongoFieldNames.STATUS;
import static run.ratchet.store.mongodb.MongoFieldNames.TAGS;
import static run.ratchet.store.mongodb.MongoFieldNames.TIMEOUT_SEC;
import static run.ratchet.store.mongodb.MongoFieldNames.ZONE_ID;
import static run.ratchet.store.mongodb.MongoStoreContext.TRANSACTION_OPTIONS;

import com.mongodb.client.ClientSession;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.ReturnDocument;
import com.mongodb.client.model.UpdateOptions;
import com.mongodb.client.result.UpdateResult;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import java.util.function.Predicate;
import org.bson.BsonType;
import org.bson.Document;
import org.bson.conversions.Bson;
import run.ratchet.api.JobFilter;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobQuerySortField;
import run.ratchet.api.JobType;
import run.ratchet.api.KeyRule;
import run.ratchet.api.NodeTagFilter;
import run.ratchet.api.RecurringOverlapPolicy;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.spi.ProtectedSurface;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.query.JobQueryCursor;
import run.ratchet.store.spi.ArchivedRecurringJob;
import run.ratchet.store.spi.RecurringClaim;
import run.ratchet.store.spi.RecurringClaimScan;
import run.ratchet.store.spi.RecurringExecutionPlan;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.store.spi.RecurringScanPosition;
import run.ratchet.store.spi.StoredRecurringJob;
import run.ratchet.store.util.JobEncryption;
import run.ratchet.store.util.RecurringScan;

/**
 * MongoDB implementation of {@link RecurringJobStore} over the dedicated {@code
 * scheduler_recurring_job} and {@code scheduler_recurring_job_archive} collections.
 *
 * <p>Each accepted master is leased atomically after the scan. Create and cancel use transactions
 * to keep the shared business-key reservation atomic with the recurring owner document.
 */
final class MongoRecurringJobOperations implements RecurringJobStore {

  // Window during which a claimed row is invisible to other claimers. The worker is expected to
  // call advanceNextFire (which clears the claim token) or releaseClaim before the lease expires;
  // if the worker crashes mid-process, the lease times out and the row becomes claimable again
  // automatically. 5 minutes matches the upper bound of a typical executor tick + child enqueue.
  private static final long CLAIM_LEASE_SECONDS = 300L;

  // Sentinel for unclaimed rows: claim_expires_at = epoch is always strictly less than now, so
  // the claim filter (lte(claim_expires_at, now)) trivially matches. Sticking with a date
  // sentinel avoids the null-vs-missing-field comparison quirks that bit the first cut of this
  // implementation.
  private static final Date UNCLAIMED = new Date(0L);
  private static final List<String> TEMPLATE_FIELDS =
      List.of(
          CRON_EXPR,
          ZONE_ID,
          PRIORITY_FIELD,
          MAX_RETRIES_FIELD,
          BACKOFF_POLICY,
          BACKOFF_PARAM_MS,
          TIMEOUT_SEC,
          PAYLOAD,
          ON_SUCCESS_PAYLOAD,
          ON_FAILURE_PAYLOAD,
          BUSINESS_KEY,
          RESOURCE_NAME,
          EXECUTION_TARGET,
          "encrypted_payload",
          MISFIRE_POLICY,
          MAX_CATCH_UP_EXECUTIONS,
          OVERLAP_POLICY);

  private final MongoStoreContext ctx;
  private final MongoBusinessKeyReservations reservations;

  private final MongoJobCrudOperations crud;

  MongoRecurringJobOperations(
      MongoStoreContext ctx,
      MongoBusinessKeyReservations reservations,
      MongoJobCrudOperations crud) {
    this.ctx = ctx;
    this.reservations = reservations;
    this.crud = Objects.requireNonNull(crud, "crud");
  }

  @Override
  public RecurringClaimScan claimRecurringExecutions(
      int limit,
      String nodeId,
      NodeTagFilter tagFilter,
      Set<String> annotationKeys,
      RecurringScanPosition resumeAfter,
      Predicate<RecurringJobDefinition> accept) {
    if (limit <= 0) {
      return new RecurringClaimScan(List.of(), List.of(), null);
    }
    Date nowDate = new Date();
    List<Bson> clauses = new ArrayList<>();
    clauses.add(eq(IS_PAUSED, false));
    clauses.add(eligibleForNode(annotationKeys));
    clauses.add(lte(NEXT_FIRE, nowDate));
    // Unclaimed or lease expired: claim_expires_at is the epoch sentinel (set on create / release
    // / advance) or a past timestamp (lease aged out after a crash).
    clauses.add(lte(CLAIM_EXPIRES_AT, nowDate));
    if (tagFilter != null && !tagFilter.isUnfiltered()) {
      if (!tagFilter.requireTags().isEmpty()) {
        clauses.add(in(TAGS, tagFilter.requireTags()));
      }
      if (!tagFilter.excludeTags().isEmpty()) {
        // nor(in(TAGS, excludes)) matches docs whose tags array contains none of the excluded tags,
        // and also matches docs that have no tags field at all — same semantics as the SQL
        // NOT EXISTS guard against scheduler_job_tag.
        clauses.add(nor(in(TAGS, tagFilter.excludeTags())));
      }
    }
    Bson filter = and(clauses);
    Bson sort = new Document(PRIORITY_FIELD, -1).append(NEXT_FIRE, 1).append(ID, 1);
    Bson query = filter;
    if (resumeAfter != null) {
      int priority = resumeAfter.priority();
      Date fire = Date.from(resumeAfter.nextFire());
      query =
          and(
              filter,
              // An array is sorted by one element but can match with another, so it would come back
              // after every position. Decoding refuses it. A scan from the front reports it.
              nor(
                  Filters.type(PRIORITY_FIELD, BsonType.ARRAY),
                  Filters.type(NEXT_FIRE, BsonType.ARRAY)),
              Filters.or(
                  lt(PRIORITY_FIELD, priority),
                  and(eq(PRIORITY_FIELD, priority), Filters.gt(NEXT_FIRE, fire)),
                  and(
                      eq(PRIORITY_FIELD, priority),
                      eq(NEXT_FIRE, fire),
                      Filters.gt(ID, resumeAfter.id()))));
    }

    // Finish decoding before taking any leases so a failed scan cannot strand good masters.
    RecurringScan scan = new RecurringScan(limit, accept);
    int bound = (int) Math.min(Integer.MAX_VALUE, (long) limit * RecurringScan.MAX_PAGES);
    Map<UUID, Document> originals = new HashMap<>();
    boolean sawEveryDueMaster = true;
    try (var cursor =
        ctx.recurringJobs().find(query).sort(sort).limit(bound).batchSize(limit).iterator()) {
      while (sawEveryDueMaster && cursor.hasNext()) {
        Document doc = cursor.next();
        UUID id = doc.get(ID, UUID.class);
        // Read these defensively: a damaged value must not stop the scan. Decoding reports it.
        int priority =
            doc.get(PRIORITY_FIELD) instanceof Number value ? value.intValue() : Integer.MAX_VALUE;
        Instant fire = doc.get(NEXT_FIRE) instanceof Date value ? value.toInstant() : Instant.EPOCH;
        String key = doc.get(BUSINESS_KEY) instanceof String value ? value : null;
        int count = scan.acceptedCount();
        sawEveryDueMaster =
            scan.examine(
                new RecurringScanPosition(priority, fire, id),
                key,
                () -> {
                  RecurringJobDefinition definition = hydrate(doc);
                  // A damaged tag would otherwise fail the entire batch at commit.
                  List.copyOf(doc.getList(TAGS, String.class, List.of()));
                  return definition;
                });
        if (scan.acceptedCount() > count) {
          originals.put(id, doc);
        }
      }
    }
    List<RecurringClaim> claims = new ArrayList<>();
    FindOneAndUpdateOptions options =
        new FindOneAndUpdateOptions().returnDocument(ReturnDocument.BEFORE);
    try {
      for (RecurringJobDefinition definition : scan.accepted()) {
        UUID token = UUID.randomUUID();
        Date until = Date.from(Instant.now().plusSeconds(CLAIM_LEASE_SECONDS));
        Bson lease = combine(set(CLAIM_TOKEN, token), set(CLAIM_EXPIRES_AT, until));
        // Added before the write, because the server can take the lease and the reply can be lost.
        RecurringClaim claim = new RecurringClaim(definition, token);
        claims.add(claim);
        Document before =
            ctx.recurringJobs()
                .findOneAndUpdate(
                    and(
                        filter,
                        eq(ID, definition.id()),
                        eq(NEXT_FIRE, Date.from(definition.nextFire()))),
                    lease,
                    options);
        // Another node can hold the lease. An edit can also keep next_fire, and then a later poll
        // has to evaluate the new definition.
        if (before == null || !before.equals(originals.get(definition.id()))) {
          releaseClaim(claim);
          claims.remove(claims.size() - 1);
        }
      }
      return scan.result(claims, sawEveryDueMaster);
    } catch (RuntimeException failure) {
      for (RecurringClaim claim : claims) {
        try {
          releaseClaim(claim);
        } catch (RuntimeException cleanup) {
          if (cleanup != failure) {
            failure.addSuppressed(cleanup);
          }
        }
      }
      throw failure;
    }
  }

  @Override
  public boolean supportsOverlapPolicy(RecurringOverlapPolicy policy) {
    return true;
  }

  @Override
  public Set<UUID> commitRecurringExecutions(List<RecurringExecutionPlan> plans) {
    if (plans.isEmpty()) {
      return Set.of();
    }
    try (ClientSession session = ctx.startSession()) {
      return session.withTransaction(
          () -> {
            Set<UUID> skipped = new HashSet<>();
            List<JobEntity> children = new ArrayList<>();
            var tagsByMaster = new HashMap<UUID, List<String>>();
            for (RecurringExecutionPlan plan : plans) {
              RecurringClaim claim = plan.claim();
              Bson owned =
                  and(
                      claimFilter(claim),
                      Filters.gt(CLAIM_EXPIRES_AT, new Date()),
                      eq(IS_PAUSED, false));
              Document doc = ctx.recurringJobs().find(session, owned).first();
              if (doc == null) {
                throw new RatchetTransientStoreException("Recurring claim is stale");
              }
              UUID id = claim.definition().id();
              if (plan.skipsWhileRunActive()
                  && ctx.jobs()
                          .find(
                              session,
                              and(
                                  eq(RECURRING_MASTER_ID, id),
                                  Filters.in(STATUS, MongoStoreContext.ACTIVE_STATUSES)))
                          .projection(include(ID))
                          .first()
                      != null) {
                skipped.add(id);
              } else {
                children.addAll(plan.children());
              }
              tagsByMaster.put(id, doc.getList(TAGS, String.class, List.of()));
              if (plan.nextFire() == null) {
                archive(session, doc, ArchiveReason.EXHAUSTED);
                reservations.releaseByOwner(session, claim.definition().id());
                if (ctx.recurringJobs().deleteOne(session, owned).getDeletedCount() != 1) {
                  throw new RatchetTransientStoreException("Recurring claim is stale");
                }
              } else if (ctx.recurringJobs()
                      .updateOne(
                          session,
                          owned,
                          combine(
                              set(NEXT_FIRE, Date.from(plan.nextFire())),
                              set(CLAIM_TOKEN, null),
                              set(CLAIM_EXPIRES_AT, UNCLAIMED)))
                      .getMatchedCount()
                  != 1) {
                throw new RatchetTransientStoreException("Recurring claim is stale");
              }
            }
            crud.insertRecurringChildren(session, children, tagsByMaster);
            return skipped;
          },
          TRANSACTION_OPTIONS);
    }
  }

  @Override
  public void releaseClaim(RecurringClaim claim) {
    ctx.recurringJobs()
        .updateOne(
            claimFilter(claim), combine(set(CLAIM_TOKEN, null), set(CLAIM_EXPIRES_AT, UNCLAIMED)));
  }

  private Bson claimFilter(RecurringClaim claim) {
    if (claim.token() == null) {
      throw new IllegalArgumentException("Mongo recurring operations require a claim token");
    }
    return and(
        eq(ID, claim.definition().id()),
        eq(CLAIM_TOKEN, claim.token()),
        eq(NEXT_FIRE, Date.from(claim.definition().nextFire())));
  }

  @Override
  public void advanceNextFire(UUID id, Instant nextFire) {
    // Legacy UUID-only callers cannot prove ownership of an active claim.
    long matched =
        ctx.recurringJobs()
            .updateOne(
                and(eq(ID, id), eq(CLAIM_TOKEN, null)),
                combine(
                    set(NEXT_FIRE, Date.from(nextFire)),
                    set(CLAIM_TOKEN, null),
                    set(CLAIM_EXPIRES_AT, UNCLAIMED)))
            .getMatchedCount();
    if (matched == 0) {
      throw new RatchetTransientStoreException(
          "Recurring UUID-only advance requires an unclaimed master");
    }
  }

  @Override
  public void releaseClaim(UUID id) {
    ctx.recurringJobs()
        .updateOne(
            and(eq(ID, id), eq(CLAIM_TOKEN, null)),
            combine(set(CLAIM_TOKEN, null), set(CLAIM_EXPIRES_AT, UNCLAIMED)));
  }

  private static Bson eligibleForNode(Set<String> keys) {
    return Filters.or(ne(TAGS, ANNOTATION_TAG), in(BUSINESS_KEY, keys));
  }

  @Override
  public Set<String> findRecurringAnnotationKeys() {
    Set<String> keys = new HashSet<>();
    for (Document doc :
        ctx.recurringJobs()
            .find(eq(TAGS, ANNOTATION_TAG))
            .projection(new Document(BUSINESS_KEY, 1).append(ID, 0))) {
      if (doc.get(BUSINESS_KEY) instanceof String key) {
        keys.add(key);
      }
    }
    return keys;
  }

  @Override
  public Optional<Instant> findEarliestRecurringNextFire(Set<String> annotationKeys) {
    Document doc =
        ctx.recurringJobs()
            .find(and(eq(IS_PAUSED, false), eligibleForNode(annotationKeys)))
            .sort(new Document(NEXT_FIRE, 1))
            .limit(1)
            .first();
    if (doc == null) {
      return Optional.empty();
    }
    Date d = doc.getDate(NEXT_FIRE);
    return d == null ? Optional.empty() : Optional.of(d.toInstant());
  }

  @Override
  public boolean pauseRecurring(UUID id) {
    UpdateResult r =
        ctx.recurringJobs()
            .updateOne(
                and(eq(ID, id), eq(IS_PAUSED, false)),
                combine(
                    set(IS_PAUSED, true),
                    set(PAUSED_AT, new Date()),
                    set(CLAIM_TOKEN, null),
                    set(CLAIM_EXPIRES_AT, UNCLAIMED)));
    return r.getModifiedCount() > 0;
  }

  @Override
  public boolean resumeRecurring(UUID id) {
    UpdateResult r =
        ctx.recurringJobs()
            .updateOne(
                and(eq(ID, id), eq(IS_PAUSED, true)),
                combine(set(IS_PAUSED, false), set(PAUSED_AT, null)));
    return r.getModifiedCount() > 0;
  }

  @Override
  public boolean cancelRecurringAndArchive(UUID id, ArchiveReason reason) {
    // Wrap archive + live-delete in a Mongo transaction so concurrent cancels can't double-
    // archive and a mid-flight crash can't leave the archive without its live counterpart.
    // Requires a replica set or sharded cluster (standalone mongod does not support sessions);
    // production deployments must use one.
    try (ClientSession session = ctx.startSession()) {
      return session.withTransaction(
          () -> {
            Document doc = ctx.recurringJobs().find(session, eq(ID, id)).first();
            if (doc == null) {
              return Boolean.FALSE;
            }
            archive(session, doc, reason);
            reservations.releaseByOwner(session, id);
            ctx.recurringJobs().deleteOne(session, eq(ID, id));
            return Boolean.TRUE;
          },
          TRANSACTION_OPTIONS);
    }
  }

  @Override
  public Optional<ArchivedRecurringJob> findArchivedRecurring(UUID id) {
    Document doc = ctx.recurringJobArchive().find(eq(ID, id)).first();
    return doc == null ? Optional.empty() : Optional.of(hydrateArchived(doc));
  }

  @Override
  public int cancelOrphanedRecurringAnnotationJobs(
      Set<String> knownBusinessKeys, Instant nodeStartTime) {
    Bson base =
        and(
            ne(BUSINESS_KEY, null),
            lt(CREATED_AT, Date.from(nodeStartTime)),
            eq(TAGS, RecurringJobStore.ANNOTATION_TAG));
    Bson filter =
        knownBusinessKeys.isEmpty() ? base : and(base, nin(BUSINESS_KEY, knownBusinessKeys));
    return cancelMatching(filter);
  }

  @Override
  public int cancelRecurringJobsByTag(String tag) {
    return cancelMatching(eq("tags", tag));
  }

  @Override
  public boolean cancelRecurringJobByBusinessKey(String businessKey) {
    return cancelMatching(eq(BUSINESS_KEY, businessKey)) > 0;
  }

  @Override
  public int cancelRecurringJobsByBusinessKeys(Set<String> businessKeys) {
    if (businessKeys.isEmpty()) {
      return 0;
    }
    return cancelMatching(in(BUSINESS_KEY, businessKeys));
  }

  @Override
  public UUID createRecurring(RecurringJobDefinition d, List<String> tags) {
    Document doc = toDocument(d).append(TAGS, tags.stream().distinct().toList());
    try {
      if (d.businessKey() == null) {
        ctx.recurringJobs().insertOne(doc);
      } else {
        try (ClientSession session = ctx.startSession()) {
          session.withTransaction(
              () -> {
                reservations.reserveRecurring(session, d.businessKey(), d.id());
                ctx.recurringJobs().insertOne(session, doc);
                return true;
              },
              TRANSACTION_OPTIONS);
        }
      }
    } catch (RuntimeException e) {
      if (ctx.constraintDetector().isDuplicateBusinessKey(e)) {
        throw new RatchetTransientStoreException(
            "Active business key in use for recurring master " + d.id(), e);
      }
      throw ctx.translateTransientStoreException("create recurring", e);
    }
    return d.id();
  }

  @Override
  public boolean updateRecurring(UUID id, RecurringJobDefinition definition, List<String> tags) {
    return updateRecurring(id, definition, tags, false);
  }

  @Override
  public boolean updateRecurringPreservingExecutionTarget(
      UUID id, RecurringJobDefinition definition, List<String> tags) {
    return updateRecurring(id, definition, tags, true);
  }

  private boolean updateRecurring(
      UUID id, RecurringJobDefinition d, List<String> tags, boolean preserveTarget) {
    boolean active = JobEncryption.activeFor(d.encryptedPayload());
    String zone = d.zoneId() != null ? d.zoneId() : "UTC";
    var values =
        new Document(TAGS, tags.stream().distinct().toList())
            .append(PRIORITY_FIELD, d.priority())
            .append(MAX_RETRIES_FIELD, d.maxRetries())
            .append(BACKOFF_POLICY, d.backoffPolicy() != null ? d.backoffPolicy().name() : "NONE")
            .append(BACKOFF_PARAM_MS, d.backoffParamMs())
            .append(TIMEOUT_SEC, d.timeoutSec())
            .append(CRON_EXPR, d.cronExpr())
            .append(ZONE_ID, zone)
            .append(
                PAYLOAD,
                DocumentMapper.encryptedRecurringColumn(
                    d.payload(), active, ProtectedSurface.PAYLOAD_ARGS, id))
            .append(
                ON_SUCCESS_PAYLOAD,
                DocumentMapper.encryptedRecurringColumn(
                    d.onSuccessPayload(), active, ProtectedSurface.ON_SUCCESS_PAYLOAD, id))
            .append(
                ON_FAILURE_PAYLOAD,
                DocumentMapper.encryptedRecurringColumn(
                    d.onFailurePayload(), active, ProtectedSurface.ON_FAILURE_PAYLOAD, id))
            .append(RESOURCE_NAME, d.resourceName())
            .append(MISFIRE_POLICY, d.misfirePolicy().action().name())
            .append(MAX_CATCH_UP_EXECUTIONS, d.misfirePolicy().maxCatchUpExecutions())
            .append(OVERLAP_POLICY, d.overlapPolicy().name())
            .append("encrypted_payload", active)
            .append(CLAIM_TOKEN, null)
            .append(CLAIM_EXPIRES_AT, UNCLAIMED);
    if (!preserveTarget) {
      values.append(
          EXECUTION_TARGET,
          KeyRule.EXECUTION_TARGET.normalizeOptionalForLookup(d.executionTarget()));
    }
    // Without $literal, a pipeline reads text that starts with $ as a field path.
    values.replaceAll((field, value) -> literal(value));
    // The document decides whether next_fire stays, because a run may have started since the caller
    // read it.
    var sameSchedule =
        new Document(
            "$and",
            List.of(
                new Document("$eq", List.of("$" + CRON_EXPR, literal(d.cronExpr()))),
                new Document("$eq", List.of("$" + ZONE_ID, literal(zone)))));
    values.append(
        NEXT_FIRE,
        new Document(
            "$cond", List.of(sameSchedule, "$" + NEXT_FIRE, literal(Date.from(d.nextFire())))));
    UpdateResult result =
        ctx.recurringJobs()
            .updateOne(
                eq(ID, id),
                List.of(new Document("$set", values)),
                new UpdateOptions().upsert(false));
    return result.getMatchedCount() > 0;
  }

  private static Document literal(Object value) {
    return new Document("$literal", value);
  }

  @Override
  public Optional<RecurringJobDefinition> replaceRecurringTags(
      RecurringJobDefinition expected, List<String> tags) {
    UUID id = expected.id();
    var distinctTags = tags.stream().distinct().toList();
    var requested = Set.copyOf(distinctTags);
    while (true) {
      Document doc = ctx.recurringJobs().find(eq(ID, id)).first();
      if (doc == null) return Optional.empty();
      var stored = hydrate(doc);
      if (!stored.sameTemplate(expected)
          || requested.equals(Set.copyOf(doc.getList(TAGS, String.class, List.of())))) {
        return Optional.of(stored);
      }
      // Match the original ciphertext. A null value also matches a missing field.
      var filter = new Document(ID, id);
      for (String field : TEMPLATE_FIELDS) {
        filter.put(field, doc.get(field));
      }
      Document updated =
          ctx.recurringJobs()
              .findOneAndUpdate(
                  filter,
                  set(TAGS, distinctTags),
                  new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER));
      if (updated != null) return Optional.of(hydrate(updated));
    }
  }

  @Override
  public Optional<RecurringJobDefinition> getRecurring(UUID id) {
    Document doc = ctx.recurringJobs().find(eq(ID, id)).first();
    return doc == null ? Optional.empty() : Optional.of(hydrate(doc));
  }

  @Override
  public Optional<RecurringJobDefinition> findRecurringByBusinessKey(String businessKey) {
    Document doc = ctx.recurringJobs().find(eq(BUSINESS_KEY, businessKey)).limit(1).first();
    return doc == null ? Optional.empty() : Optional.of(hydrate(doc));
  }

  @Override
  public List<RecurringJobDefinition> searchRecurring(JobFilter filter, int limit, int offset) {
    return search(filter, limit, offset, MongoRecurringJobOperations::hydrate);
  }

  @Override
  public List<StoredRecurringJob> searchStoredRecurring(JobFilter filter, int limit, int offset) {
    return search(
        filter,
        limit,
        offset,
        doc ->
            StoredRecurringJob.read(
                () -> hydrate(doc), () -> DocumentMapper.recurringMetadata(doc)));
  }

  private <T> List<T> search(
      JobFilter filter, int limit, int offset, Function<Document, T> mapper) {
    if (limit < 1 || offset < 0) throw new IllegalArgumentException("Invalid page bounds");
    List<Bson> pipeline = recurringQueryPipeline(filter);
    String sort = recurringSortField(filter);
    boolean seek = false;
    if (filter.cursor() != null && !filter.cursor().isBlank()) {
      var cursor = JobQueryCursor.decode(filter.cursor());
      if (cursor.matchesFilterSort(filter)) {
        Object value =
            switch (cursor.sortField()) {
              case CREATED_AT, UPDATED_AT, SCHEDULED_TIME ->
                  Date.from(Instant.parse(cursor.sortValue()));
              case PRIORITY -> Integer.valueOf(cursor.sortValue());
              case STATUS -> cursor.sortValue();
            };
        String op = filter.sortAscending() ? "$gt" : "$lt";
        pipeline.add(
            new Document(
                "$match",
                new Document(
                    "$or",
                    List.of(
                        new Document(sort, new Document(op, value)),
                        new Document(sort, value)
                            .append("_id", new Document(op, cursor.jobId()))))));
        seek = true;
      }
    }
    int direction = filter.sortAscending() ? 1 : -1;
    pipeline.add(new Document("$sort", new Document(sort, direction).append("_id", direction)));
    if (!seek && offset > 0) pipeline.add(new Document("$skip", offset));
    pipeline.add(new Document("$limit", limit));
    List<T> result = new ArrayList<>();
    for (Document doc : ctx.recurringJobs().aggregate(pipeline)) result.add(mapper.apply(doc));
    return result;
  }

  @Override
  public long countRecurring(JobFilter filter) {
    List<Bson> pipeline = recurringQueryPipeline(filter);
    pipeline.add(new Document("$count", "count"));
    Document row = ctx.recurringJobs().aggregate(pipeline).first();
    return row == null ? 0L : ((Number) row.get("count")).longValue();
  }

  private List<Bson> recurringQueryPipeline(JobFilter f) {
    List<Bson> conditions = new ArrayList<>();
    if ((f.types() != null && !f.types().isEmpty() && !f.types().contains(JobType.RECURRING))
        || f.idempotencyKey() != null
        || f.pickedBy() != null
        || f.traceCorrelationId() != null
        || f.parentJobId() != null) conditions.add(new Document("$expr", false));
    if (f.statuses() != null && !f.statuses().isEmpty())
      conditions.add(in("query_status", f.statuses().stream().map(Enum::name).toList()));
    if (f.priorities() != null && !f.priorities().isEmpty())
      conditions.add(
          in(PRIORITY_FIELD, f.priorities().stream().map(JobPriority::persistedCode).toList()));
    if (f.businessKey() != null) conditions.add(eq(BUSINESS_KEY, f.businessKey()));
    if (f.resourceName() != null) conditions.add(eq(RESOURCE_NAME, f.resourceName()));
    if (f.callerPrincipal() != null) conditions.add(eq(CALLER_PRINCIPAL, f.callerPrincipal()));
    if (f.targetClass() != null) conditions.add(eq("payload.target", f.targetClass()));
    if (f.tags() != null && !f.tags().isEmpty()) conditions.add(in(TAGS, f.tags()));
    if (f.createdAfter() != null)
      conditions.add(new Document(CREATED_AT, new Document("$gte", Date.from(f.createdAfter()))));
    if (f.createdBefore() != null)
      conditions.add(new Document(CREATED_AT, new Document("$lte", Date.from(f.createdBefore()))));
    if (f.scheduledAfter() != null)
      conditions.add(new Document(NEXT_FIRE, new Document("$gte", Date.from(f.scheduledAfter()))));
    if (f.scheduledBefore() != null)
      conditions.add(new Document(NEXT_FIRE, new Document("$lte", Date.from(f.scheduledBefore()))));
    if (f.updatedAfter() != null)
      conditions.add(new Document(CREATED_AT, new Document("$gte", Date.from(f.updatedAfter()))));
    List<Bson> pipeline = new ArrayList<>();
    pipeline.add(
        new Document(
            "$addFields",
            new Document(
                "query_status",
                new Document(
                    "$cond",
                    List.of(
                        new Document("$eq", List.of("$is_paused", true)), "PAUSED", "PENDING")))));
    if (!conditions.isEmpty()) pipeline.add(new Document("$match", and(conditions)));
    if (f.propertyFilters() != null)
      f.propertyFilters()
          .forEach(
              (key, values) -> {
                if (values == null || values.isEmpty()) {
                  pipeline.add(new Document("$match", new Document("$expr", false)));
                  return;
                }
                Document propertyMatch =
                    new Document("$expr", new Document("$eq", List.of("$job_id", "$$owner")))
                        .append("property_key", key)
                        .append("value", new Document("$in", new ArrayList<>(values)));
                pipeline.add(
                    new Document(
                        "$lookup",
                        new Document("from", ctx.jobProperties().getNamespace().getCollectionName())
                            .append("let", new Document("owner", "$_id"))
                            .append(
                                "pipeline",
                                List.of(
                                    new Document("$match", propertyMatch),
                                    new Document("$limit", 1)))
                            .append("as", "query_property")));
                pipeline.add(
                    new Document(
                        "$match", new Document("query_property.0", new Document("$exists", true))));
              });
    return pipeline;
  }

  private static String recurringSortField(JobFilter filter) {
    var field = filter.sortField() == null ? JobQuerySortField.CREATED_AT : filter.sortField();
    return switch (field) {
      case CREATED_AT, UPDATED_AT -> CREATED_AT;
      case SCHEDULED_TIME -> NEXT_FIRE;
      case PRIORITY -> PRIORITY_FIELD;
      case STATUS -> "query_status";
    };
  }

  @Override
  public List<RecurringJobDefinition> listAll() {
    List<RecurringJobDefinition> out = new ArrayList<>();
    for (Document doc : ctx.recurringJobs().find()) {
      out.add(hydrate(doc));
    }
    return out;
  }

  private int cancelMatching(Bson filter) {
    // Bulk cancel must satisfy the same atomicity contract as the single-id path: archive
    // every matched doc and delete every matched doc, or neither, with no possibility of a
    // partial commit. Wrap both writes in a Mongo transaction.
    try (ClientSession session = ctx.startSession()) {
      Integer result =
          session.withTransaction(
              () -> {
                List<Document> docs = new ArrayList<>();
                for (Document doc : ctx.recurringJobs().find(session, filter)) {
                  docs.add(doc);
                }
                if (docs.isEmpty()) {
                  return 0;
                }
                List<UUID> ids = new ArrayList<>(docs.size());
                for (Document doc : docs) {
                  archive(session, doc, ArchiveReason.CANCELED);
                  UUID id = doc.get(ID, UUID.class);
                  if (id != null) {
                    ids.add(id);
                  }
                }
                if (!ids.isEmpty()) {
                  reservations.releaseByOwners(session, ids);
                  ctx.recurringJobs().deleteMany(session, in(ID, ids));
                }
                return docs.size();
              },
              TRANSACTION_OPTIONS);
      return result;
    }
  }

  private void archive(ClientSession session, Document live, ArchiveReason reason) {
    ctx.recurringJobArchive().insertOne(session, archiveSnapshot(live, reason));
  }

  private Document archiveSnapshot(Document live, ArchiveReason reason) {
    Document archive = new Document();
    archive.put(ID, live.get(ID));
    archive.put(CRON_EXPR, live.get(CRON_EXPR));
    archive.put(ZONE_ID, live.get(ZONE_ID));
    archive.put(PAYLOAD, live.get(PAYLOAD));
    archive.put(ON_SUCCESS_PAYLOAD, live.get(ON_SUCCESS_PAYLOAD));
    archive.put(ON_FAILURE_PAYLOAD, live.get(ON_FAILURE_PAYLOAD));
    archive.put(BUSINESS_KEY, live.get(BUSINESS_KEY));
    archive.put(EXECUTION_TARGET, live.get(EXECUTION_TARGET));
    archive.put(CREATED_AT, live.get(CREATED_AT));
    archive.put(CALLER_PRINCIPAL, live.get(CALLER_PRINCIPAL));
    archive.put(ARCHIVED_AT, new Date());
    archive.put(ARCHIVE_REASON, reason.name());
    return archive;
  }

  private static Document toDocument(RecurringJobDefinition d) {
    Document doc = DocumentMapper.toRecurringDocument(d);
    doc.put(CLAIM_TOKEN, null);
    doc.put(CLAIM_EXPIRES_AT, UNCLAIMED);
    return doc;
  }

  private static RecurringJobDefinition hydrate(Document doc) {
    return DocumentMapper.toRecurringJobDefinition(doc);
  }

  private static ArchivedRecurringJob hydrateArchived(Document doc) {
    return new ArchivedRecurringJob(
        doc.get(ID, UUID.class),
        doc.getString(BUSINESS_KEY),
        doc.getString(CRON_EXPR),
        doc.getString(ZONE_ID),
        doc.getString(EXECUTION_TARGET),
        doc.getString(CALLER_PRINCIPAL),
        DocumentMapper.toInstant(doc.getDate(CREATED_AT)),
        DocumentMapper.toInstant(doc.getDate(ARCHIVED_AT)),
        ArchiveReason.valueOf(doc.getString(ARCHIVE_REASON)));
  }
}
