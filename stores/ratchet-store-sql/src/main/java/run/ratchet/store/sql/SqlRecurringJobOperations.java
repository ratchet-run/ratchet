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

import jakarta.persistence.Query;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import run.ratchet.api.JobFilter;
import run.ratchet.api.KeyRule;
import run.ratchet.api.NodeTagFilter;
import run.ratchet.api.RecurringOverlapPolicy;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.spi.ProtectedSurface;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.internal.NativeQueries;
import run.ratchet.store.spi.ArchivedRecurringJob;
import run.ratchet.store.spi.RecurringClaim;
import run.ratchet.store.spi.RecurringClaimScan;
import run.ratchet.store.spi.RecurringExecutionPlan;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.store.spi.RecurringScanPosition;
import run.ratchet.store.spi.StoredRecurringJob;
import run.ratchet.store.spi.TagStore;
import run.ratchet.store.util.JobEncryption;
import run.ratchet.store.util.RecurringJobRows;
import run.ratchet.store.util.RecurringScan;
import run.ratchet.store.util.RowValues;

/**
 * Reads and updates recurring masters and commits their occurrences in the caller's transaction.
 */
public abstract class SqlRecurringJobOperations implements RecurringJobStore {
  // SQL Server allows 2,100 parameters per statement and Oracle 1,000 entries per IN list.
  private static final int ANNOTATION_KEY_BLOCK_SIZE = 500;
  private static final int ARCHIVE_CHUNK_SIZE = 500;
  private static final String ARCHIVED_BY_ID =
      "SELECT id, business_key, cron_expr, zone_id, execution_target, caller_principal, created_at,"
          + " archived_at, archive_reason FROM scheduler_recurring_job_archive WHERE id = ?";

  private final AbstractSqlStoreContext context;
  private final SqlDialectCodec codec;
  private final String insertSql;
  private final String updateSql;
  private final String updatePreservingTargetSql;
  private final BiConsumer<String, UUID> reserveBusinessKey;

  private final Consumer<List<JobEntity>> insertChildren;
  private final TagStore occurrenceTags;
  private final String currentClaimSql;
  private final String selectColumns;
  private final RecurringSqlQuery.Dialect queryDialect;
  private final String listAllSql;
  private final String byIdSql;
  private final String byBusinessKeySql;
  private final String earliestFireSql;
  private final String pauseSql;
  private final String resumeSql;

  protected SqlRecurringJobOperations(
      AbstractSqlStoreContext context,
      SqlDialectCodec codec,
      String selectColumns,
      String insertSql,
      String updateSql,
      BiConsumer<String, UUID> reserveBusinessKey,
      TagStore occurrenceTags,
      Consumer<List<JobEntity>> insertChildren) {
    this.context = context;
    this.codec = codec;
    this.insertSql = insertSql;
    this.updateSql = updateSql;
    String payloadParameter = codec.payloadParameter();
    updatePreservingTargetSql =
        """
        UPDATE scheduler_recurring_job SET
          priority = ?, max_retries = ?, backoff_policy = ?, backoff_param_ms = ?, timeout_sec = ?,
          next_fire = CASE WHEN cron_expr = ? AND zone_id = ? THEN next_fire ELSE ? END,
          cron_expr = ?, zone_id = ?,
          payload = %1$s, on_success_payload = %1$s, on_failure_payload = %1$s,
          resource_name = ?, encrypted_payload = ?, misfire_policy = ?,
          max_catch_up_executions = ?, overlap_policy = ?
        WHERE id = ?
        """
            .formatted(payloadParameter);
    this.reserveBusinessKey = reserveBusinessKey;
    this.occurrenceTags = occurrenceTags;
    this.insertChildren = Objects.requireNonNull(insertChildren, "insertChildren");
    String paused = codec == SqlDialectCodec.SQLSERVER ? "1" : "TRUE";
    String unpaused = codec == SqlDialectCodec.SQLSERVER ? "0" : "FALSE";
    this.selectColumns = selectColumns;
    queryDialect =
        switch (codec) {
          case MYSQL -> RecurringSqlQuery.Dialect.MYSQL;
          case POSTGRESQL -> RecurringSqlQuery.Dialect.POSTGRESQL;
          case ORACLE -> RecurringSqlQuery.Dialect.ORACLE;
          case SQLSERVER -> RecurringSqlQuery.Dialect.SQLSERVER;
        };
    listAllSql = "SELECT " + selectColumns + " FROM scheduler_recurring_job";
    byIdSql = listAllSql + " WHERE id = ?";
    String businessKeyRow = selectColumns + " FROM scheduler_recurring_job WHERE business_key = ?";
    byBusinessKeySql =
        switch (codec) {
          case MYSQL, POSTGRESQL -> "SELECT " + businessKeyRow + " LIMIT 1";
          case ORACLE -> "SELECT " + businessKeyRow + " FETCH FIRST 1 ROWS ONLY";
          case SQLSERVER -> "SELECT TOP 1 " + businessKeyRow;
        };
    earliestFireSql =
        "SELECT MIN(r.next_fire) FROM scheduler_recurring_job r WHERE r.is_paused = " + unpaused;
    pauseSql =
        "UPDATE scheduler_recurring_job SET is_paused = "
            + paused
            + ", paused_at = "
            + codec.currentTimeSql()
            + " WHERE id = ? AND is_paused = "
            + unpaused;
    resumeSql =
        "UPDATE scheduler_recurring_job SET is_paused = "
            + unpaused
            + ", paused_at = NULL"
            + " WHERE id = ? AND is_paused = "
            + paused;
    this.currentClaimSql =
        codec.lockSqlWhere(
            "scheduler_recurring_job",
            "id = ? AND next_fire = ? AND is_paused = "
                + (codec == SqlDialectCodec.SQLSERVER ? "0" : "FALSE"),
            "id");
  }

  protected record DueFilter(NodeTagFilter tagFilter, List<String> keys) {
    public String sql() {
      String named =
          keys.isEmpty()
              ? ""
              : " OR r.business_key IN (%s)"
                  .formatted(String.join(",", Collections.nCopies(keys.size(), "?")));
      return JobClaimSqlSupport.buildTagFilterSql(tagFilter, "r", "id")
          + """
          \sAND (NOT EXISTS (SELECT 1 FROM scheduler_job_tag a
                            WHERE a.job_id = r.id AND a.tag = ?)%s)\
          """
              .formatted(named);
    }

    public int bind(Query query, int p) {
      p = JobClaimSqlSupport.bindTagFilter(query, tagFilter, p);
      query.setParameter(p++, ANNOTATION_TAG);
      for (String key : keys) {
        query.setParameter(p++, key);
      }
      return p;
    }
  }

  private static List<DueFilter> dueFilters(NodeTagFilter tagFilter, Set<String> annotationKeys) {
    if (annotationKeys.isEmpty()) return List.of(new DueFilter(tagFilter, List.of()));
    List<String> keys = annotationKeys.stream().sorted().toList();
    List<DueFilter> filters = new ArrayList<>();
    for (int i = 0; i < keys.size(); i += ANNOTATION_KEY_BLOCK_SIZE) {
      int end = Math.min(i + ANNOTATION_KEY_BLOCK_SIZE, keys.size());
      filters.add(new DueFilter(tagFilter, keys.subList(i, end)));
    }
    return filters;
  }

  /**
   * One page in claim order, locked for this transaction. The last position is the last due master
   * considered, or null when there are no more due masters.
   */
  protected record DuePage(List<Object[]> rows, RecurringScanPosition last) {
    // Public, because the dialects that create a page are in other packages.
    public DuePage {}

    static DuePage merge(List<DuePage> pages) {
      Comparator<RecurringScanPosition> order =
          Comparator.comparingInt(RecurringScanPosition::priority)
              .reversed()
              .thenComparing(RecurringScanPosition::nextFire)
              .thenComparing(p -> p.id().getMostSignificantBits(), Long::compareUnsigned)
              .thenComparing(p -> p.id().getLeastSignificantBits(), Long::compareUnsigned);
      RecurringScanPosition last =
          pages.stream().map(DuePage::last).filter(Objects::nonNull).min(order).orElse(null);
      // Untagged masters can appear in several pages. RecurringScan drops duplicates.
      List<Object[]> rows =
          pages.stream()
              .flatMap(page -> page.rows().stream())
              .filter(
                  row -> last == null || order.compare(RecurringJobRows.position(row), last) <= 0)
              .sorted(Comparator.comparing(RecurringJobRows::position, order))
              .toList();
      return new DuePage(rows, last);
    }
  }

  protected abstract DuePage lockDue(int limit, DueFilter filter, RecurringScanPosition after);

  @Override
  public final RecurringClaimScan claimRecurringExecutions(
      int limit,
      String nodeId,
      NodeTagFilter tagFilter,
      Set<String> annotationKeys,
      RecurringScanPosition resumeAfter,
      Predicate<RecurringJobDefinition> accept) {
    if (limit <= 0) {
      return new RecurringClaimScan(List.of(), List.of(), null);
    }
    try {
      List<DueFilter> filters = dueFilters(tagFilter, annotationKeys);
      RecurringScan scan = new RecurringScan(limit, accept);
      RecurringScanPosition after = resumeAfter;
      for (int page = 0; page < RecurringScan.MAX_PAGES && scan.mayContinue(); page++) {
        DuePage due;
        if (filters.size() == 1) {
          due = lockDue(limit, filters.get(0), after);
        } else {
          List<DuePage> pages = new ArrayList<>();
          for (DueFilter filter : filters) {
            pages.add(lockDue(limit, filter, after));
          }
          due = DuePage.merge(pages);
        }
        for (int i = 0; i < due.rows().size(); i++) {
          Object[] row = due.rows().get(i);
          if (!scan.examine(
              RecurringJobRows.position(row),
              (String) row[14],
              () -> RecurringJobRows.hydrate(row),
              failure -> RecurringJobRows.rankSurfaces(row, failure))) {
            return result(scan, due.last() == null && i + 1 == due.rows().size());
          }
        }
        after = due.last();
        if (after == null) {
          return result(scan, true);
        }
      }
      // Discovery can advance even when every candidate on a page was locked, so check the time
      // before each page and continue from the last position.
      RecurringClaimScan result = result(scan, false);
      return new RecurringClaimScan(result.claims(), result.unreadable(), after);
    } catch (RuntimeException e) {
      throw context.translateTransientStoreException("claim recurring (new)", e);
    }
  }

  private static RecurringClaimScan result(RecurringScan scan, boolean sawEveryDueMaster) {
    return scan.result(
        scan.accepted().stream().map(definition -> new RecurringClaim(definition, null)).toList(),
        sawEveryDueMaster);
  }

  protected static String seek(RecurringScanPosition after) {
    return after == null
        ? ""
        : """
        \sAND (r.priority < ? OR (r.priority = ? AND (r.next_fire > ? OR (r.next_fire = ? AND r.id > ?))))\
        """;
  }

  protected final int bindSeek(Query query, RecurringScanPosition after, int p) {
    if (after != null) {
      query.setParameter(p++, after.priority());
      query.setParameter(p++, after.priority());
      query.setParameter(p++, Timestamp.from(after.nextFire()));
      query.setParameter(p++, Timestamp.from(after.nextFire()));
      query.setParameter(p++, codec.uuid(after.id()));
    }
    return p;
  }

  @SuppressWarnings({"unchecked", "SqlSourceToSinkFlow"})
  protected final DuePage discoverAndLock(
      int limit,
      DueFilter filter,
      RecurringScanPosition after,
      String eligibility,
      String pagination,
      String indexHint) {
    eligibility += filter.sql();
    Query candidates =
        NativeQueries.create(
            context.em(),
            """
            SELECT r.id, r.priority, r.next_fire FROM scheduler_recurring_job r
            WHERE %s%s ORDER BY r.priority DESC, r.next_fire ASC, r.id ASC %s
            """
                .formatted(eligibility, seek(after), pagination));
    int p = filter.bind(candidates, 1);
    candidates.setParameter(bindSeek(candidates, after, p), limit);
    List<Object[]> discovered = candidates.getResultList();
    if (discovered.isEmpty()) {
      return new DuePage(List.of(), null);
    }
    String placeholders = String.join(",", Collections.nCopies(discovered.size(), "?"));
    Query locked =
        NativeQueries.create(
            context.em(),
            """
            SELECT %s FROM scheduler_recurring_job r %s
            WHERE r.id IN (%s) AND %s FOR UPDATE SKIP LOCKED
            """
                .formatted(selectColumns, indexHint, placeholders, eligibility));
    Map<UUID, Instant> discoveredFires = new LinkedHashMap<>();
    p = 1;
    for (Object[] row : discovered) {
      UUID id = RowValues.uuidOrNull(row[0]);
      discoveredFires.put(id, RowValues.instantOrNull(row[2]));
      locked.setParameter(p++, codec.uuid(id));
    }
    filter.bind(locked, p);
    List<Object[]> rows = locked.getResultList();
    Object[] tail = discovered.get(discovered.size() - 1);
    RecurringScanPosition last =
        discovered.size() < limit
            ? null
            : new RecurringScanPosition(
                ((Number) tail[1]).intValue(),
                RowValues.instantOrNull(tail[2]),
                RowValues.uuidOrNull(tail[0]));
    var ordered =
        JobClaimSqlSupport.reorderById(
            rows, new ArrayList<>(discoveredFires.keySet()), row -> RowValues.uuidOrNull(row[0]));
    // At REPEATABLE READ, the check for an active run reads the same snapshot as the discovery
    // above. Every commit that creates a run moves next_fire, so if it is unchanged, the snapshot
    // shows every run. Otherwise leave the schedule for the next poll.
    ordered.removeIf(
        row -> {
          if (!RecurringOverlapPolicy.SKIP.name().equals(RowValues.stringOrNull(row[22]))) {
            return false;
          }
          var position = RecurringJobRows.position(row);
          return !position.nextFire().equals(discoveredFires.get(position.id()));
        });
    return new DuePage(ordered, last);
  }

  @Override
  @SuppressWarnings("unchecked")
  public final List<RecurringJobDefinition> listAll() {
    List<Object[]> rows = NativeQueries.create(context.em(), listAllSql).getResultList();
    List<RecurringJobDefinition> definitions = new ArrayList<>(rows.size());
    for (Object[] row : rows) {
      definitions.add(RecurringJobRows.hydrate(row));
    }
    return definitions;
  }

  @Override
  public final List<RecurringJobDefinition> searchRecurring(
      JobFilter filter, int limit, int offset) {
    return search(filter, limit, offset, RecurringJobRows::hydrate);
  }

  @Override
  public final List<StoredRecurringJob> searchStoredRecurring(
      JobFilter filter, int limit, int offset) {
    return search(filter, limit, offset, RecurringJobRows::readStored);
  }

  private <T> List<T> search(
      JobFilter filter, int limit, int offset, Function<Object[], T> mapper) {
    return RecurringSqlQuery.search(
        context.em(), selectColumns, filter, limit, offset, queryDialect, codec::uuid, mapper);
  }

  @Override
  public final long countRecurring(JobFilter filter) {
    return RecurringSqlQuery.count(context.em(), filter, queryDialect, codec::uuid);
  }

  @Override
  public final Optional<RecurringJobDefinition> getRecurring(UUID id) {
    return findFirst(byIdSql, codec.uuid(id), RecurringJobRows::hydrate);
  }

  @Override
  public final Optional<RecurringJobDefinition> findRecurringByBusinessKey(String businessKey) {
    return findFirst(byBusinessKeySql, businessKey, RecurringJobRows::hydrate);
  }

  @Override
  public final Optional<ArchivedRecurringJob> findArchivedRecurring(UUID id) {
    return findFirst(ARCHIVED_BY_ID, codec.uuid(id), RecurringJobRows::hydrateArchived);
  }

  @SuppressWarnings("unchecked")
  private <T> Optional<T> findFirst(String sql, Object key, Function<Object[], T> hydrate) {
    List<Object[]> rows =
        NativeQueries.create(context.em(), sql).setParameter(1, key).getResultList();
    return rows.isEmpty() ? Optional.empty() : Optional.of(hydrate.apply(rows.get(0)));
  }

  @Override
  public final Set<String> findRecurringAnnotationKeys() {
    Query query =
        NativeQueries.create(
            context.em(),
            """
            SELECT r.business_key FROM scheduler_recurring_job r
            JOIN scheduler_job_tag a ON a.job_id = r.id
            WHERE a.tag = ? AND r.business_key IS NOT NULL
            """);
    query.setParameter(1, ANNOTATION_TAG);
    Set<String> keys = new HashSet<>();
    for (Object key : query.getResultList()) {
      keys.add((String) key);
    }
    return keys;
  }

  @Override
  public final Optional<Instant> findEarliestRecurringNextFire(Set<String> annotationKeys) {
    Instant earliest = null;
    for (DueFilter filter : dueFilters(NodeTagFilter.NONE, annotationKeys)) {
      Query query = NativeQueries.create(context.em(), earliestFireSql + filter.sql());
      filter.bind(query, 1);
      List<?> rows = query.getResultList();
      if (rows.isEmpty() || rows.get(0) == null) continue;
      Instant fire = earliestFireInstant(rows.get(0));
      if (fire != null && (earliest == null || fire.isBefore(earliest))) {
        earliest = fire;
      }
    }
    return Optional.ofNullable(earliest);
  }

  protected Instant earliestFireInstant(Object value) {
    return RowValues.instantOrNull(value);
  }

  @Override
  public final boolean pauseRecurring(UUID id) {
    try {
      return updatePauseState(pauseSql, id);
    } catch (RuntimeException e) {
      throw context.translateTransientStoreException("pause recurring", e);
    }
  }

  @Override
  public final boolean resumeRecurring(UUID id) {
    try {
      return updatePauseState(resumeSql, id);
    } catch (RuntimeException e) {
      throw context.translateTransientStoreException("resume recurring", e);
    }
  }

  private boolean updatePauseState(String sql, UUID id) {
    return NativeQueries.create(context.em(), sql).setParameter(1, codec.uuid(id)).executeUpdate()
        > 0;
  }

  @Override
  public final UUID createRecurring(RecurringJobDefinition definition, List<String> tags) {
    try {
      Instant created = definition.createdAt() != null ? definition.createdAt() : Instant.now();
      boolean active = JobEncryption.activeFor(definition.encryptedPayload());
      Query query = NativeQueries.create(context.em(), insertSql);
      int parameter = 1;
      query.setParameter(parameter++, codec.uuid(definition.id()));
      query.setParameter(parameter++, definition.priority());
      query.setParameter(parameter++, definition.maxRetries());
      query.setParameter(
          parameter++,
          definition.backoffPolicy() != null ? definition.backoffPolicy().name() : "NONE");
      query.setParameter(parameter++, definition.backoffParamMs());
      query.setParameter(parameter++, definition.timeoutSec());
      query.setParameter(parameter++, definition.cronExpr());
      query.setParameter(parameter++, definition.zoneId() != null ? definition.zoneId() : "UTC");
      query.setParameter(parameter++, Timestamp.from(definition.nextFire()));
      query.setParameter(parameter++, definition.paused());
      query.setParameter(
          parameter++,
          definition.pausedAt() != null ? Timestamp.from(definition.pausedAt()) : null);
      query.setParameter(
          parameter++,
          RecurringJobRows.encryptPayloadColumn(
              definition.payload(), active, ProtectedSurface.PAYLOAD_ARGS, definition.id()));
      query.setParameter(
          parameter++,
          RecurringJobRows.encryptPayloadColumn(
              definition.onSuccessPayload(),
              active,
              ProtectedSurface.ON_SUCCESS_PAYLOAD,
              definition.id()));
      query.setParameter(
          parameter++,
          RecurringJobRows.encryptPayloadColumn(
              definition.onFailurePayload(),
              active,
              ProtectedSurface.ON_FAILURE_PAYLOAD,
              definition.id()));
      query.setParameter(parameter++, definition.businessKey());
      query.setParameter(parameter++, definition.resourceName());
      query.setParameter(
          parameter++,
          KeyRule.EXECUTION_TARGET.normalizeOptionalForLookup(definition.executionTarget()));
      query.setParameter(parameter++, Timestamp.from(created));
      query.setParameter(parameter++, definition.callerPrincipal());
      query.setParameter(parameter++, active);
      query.setParameter(parameter++, definition.misfirePolicy().action().name());
      query.setParameter(parameter++, definition.misfirePolicy().maxCatchUpExecutions());
      query.setParameter(parameter, definition.overlapPolicy().name());
      query.executeUpdate();
      if (definition.businessKey() != null) {
        try {
          reserveBusinessKey.accept(definition.businessKey(), definition.id());
        } catch (RuntimeException e) {
          if (context.constraintDetector().isDuplicateKey(e)) {
            throw new RatchetTransientStoreException(
                "Active business key in use for recurring master " + definition.id(), e);
          }
          throw e;
        }
      }
      occurrenceTags.insertTags(definition.id(), tags);
      return definition.id();
    } catch (RuntimeException e) {
      throw context.translateTransientStoreException("create recurring", e);
    }
  }

  @Override
  public final boolean updateRecurring(
      UUID id, RecurringJobDefinition definition, List<String> tags) {
    try {
      return updateRecurring(id, definition, tags, false);
    } catch (RuntimeException e) {
      throw context.translateTransientStoreException("update recurring", e);
    }
  }

  @Override
  public final boolean updateRecurringPreservingExecutionTarget(
      UUID id, RecurringJobDefinition definition, List<String> tags) {
    try {
      return updateRecurring(id, definition, tags, true);
    } catch (RuntimeException e) {
      throw context.translateTransientStoreException("update recurring", e);
    }
  }

  private boolean updateRecurring(
      UUID id, RecurringJobDefinition definition, List<String> tags, boolean preserveTarget) {
    boolean active = JobEncryption.activeFor(definition.encryptedPayload());
    Query query =
        NativeQueries.create(context.em(), preserveTarget ? updatePreservingTargetSql : updateSql);
    int parameter = 1;
    query.setParameter(parameter++, definition.priority());
    query.setParameter(parameter++, definition.maxRetries());
    query.setParameter(
        parameter++,
        definition.backoffPolicy() != null ? definition.backoffPolicy().name() : "NONE");
    query.setParameter(parameter++, definition.backoffParamMs());
    query.setParameter(parameter++, definition.timeoutSec());
    // The row decides whether next_fire stays, because a run may have started since the caller read
    // it. MySQL assigns from left to right, so next_fire comes before cron_expr and zone_id.
    String zone = definition.zoneId() != null ? definition.zoneId() : "UTC";
    query.setParameter(parameter++, definition.cronExpr());
    query.setParameter(parameter++, zone);
    query.setParameter(parameter++, Timestamp.from(definition.nextFire()));
    query.setParameter(parameter++, definition.cronExpr());
    query.setParameter(parameter++, zone);
    query.setParameter(
        parameter++,
        RecurringJobRows.encryptPayloadColumn(
            definition.payload(), active, ProtectedSurface.PAYLOAD_ARGS, id));
    query.setParameter(
        parameter++,
        RecurringJobRows.encryptPayloadColumn(
            definition.onSuccessPayload(), active, ProtectedSurface.ON_SUCCESS_PAYLOAD, id));
    query.setParameter(
        parameter++,
        RecurringJobRows.encryptPayloadColumn(
            definition.onFailurePayload(), active, ProtectedSurface.ON_FAILURE_PAYLOAD, id));
    query.setParameter(parameter++, definition.resourceName());
    if (!preserveTarget) {
      query.setParameter(
          parameter++,
          KeyRule.EXECUTION_TARGET.normalizeOptionalForLookup(definition.executionTarget()));
    }
    query.setParameter(parameter++, active);
    query.setParameter(parameter++, definition.misfirePolicy().action().name());
    query.setParameter(parameter++, definition.misfirePolicy().maxCatchUpExecutions());
    query.setParameter(parameter++, definition.overlapPolicy().name());
    query.setParameter(parameter, codec.uuid(id));
    // MySQL can report zero rows for an update that changes nothing (useAffectedRows=true).
    if (query.executeUpdate() == 0 && lockRecurring(id).isEmpty()) {
      return false;
    }
    replaceTags(id, tags);
    return true;
  }

  @Override
  public final Optional<RecurringJobDefinition> replaceRecurringTags(
      RecurringJobDefinition expected, List<String> tags) {
    try {
      UUID id = expected.id();
      Optional<RecurringJobDefinition> stored = getRecurring(id);
      // Only a match may skip the lock. On MySQL at REPEATABLE READ this read can show a definition
      // that is already replaced, and the caller would retry with the two definitions in turn.
      if (stored.isEmpty()
          || (stored.get().sameTemplate(expected) && storedTags(id).equals(Set.copyOf(tags)))) {
        return stored;
      }
      Optional<RecurringJobDefinition> locked = lockRecurring(id);
      if (locked.filter(expected::sameTemplate).isPresent()) {
        replaceTags(id, tags);
      }
      return locked;
    } catch (RuntimeException e) {
      throw context.translateTransientStoreException("replace recurring tags", e);
    }
  }

  private Optional<RecurringJobDefinition> lockRecurring(UUID id) {
    return findFirst(
        codec.lockSql("scheduler_recurring_job", "id", selectColumns),
        codec.uuid(id),
        RecurringJobRows::hydrate);
  }

  @SuppressWarnings("unchecked")
  private Set<String> storedTags(UUID id) {
    List<String> tags =
        NativeQueries.create(context.em(), "SELECT tag FROM scheduler_job_tag WHERE job_id = ?")
            .setParameter(1, codec.uuid(id))
            .getResultList();
    return new HashSet<>(tags);
  }

  /** The caller holds the row lock of the master. */
  private void replaceTags(UUID id, List<String> tags) {
    if (tags.isEmpty()) {
      occurrenceTags.deleteTagsByJobId(id);
      return;
    }
    // Insert before the delete. On MySQL at REPEATABLE READ the delete locks the gaps around the
    // tags, and two nodes that delete first can each block the other one's insert.
    occurrenceTags.insertTags(id, tags);
    Query delete =
        NativeQueries.create(
            context.em(),
            "DELETE FROM scheduler_job_tag WHERE job_id = ? AND tag NOT IN ("
                + String.join(",", Collections.nCopies(tags.size(), "?"))
                + ")");
    int parameter = 1;
    delete.setParameter(parameter++, codec.uuid(id));
    for (String tag : tags) {
      delete.setParameter(parameter++, tag);
    }
    delete.executeUpdate();
  }

  @Override
  public final boolean supportsOverlapPolicy(RecurringOverlapPolicy policy) {
    return true;
  }

  @Override
  public final Set<UUID> commitRecurringExecutions(List<RecurringExecutionPlan> plans) {
    try {
      for (RecurringExecutionPlan plan : plans) {
        assertClaimCurrent(plan.claim());
      }
      Set<UUID> skipped = new HashSet<>();
      List<JobEntity> children = new ArrayList<>();
      for (RecurringExecutionPlan plan : plans) {
        UUID id = plan.claim().definition().id();
        if (plan.skipsWhileRunActive()
            && !NativeQueries.create(
                    context.em(),
                    """
                    SELECT job_id FROM scheduler_job
                    WHERE recurring_master_id = ? AND terminal_status IS NULL
                    """)
                .setParameter(1, codec.uuid(id))
                .setMaxResults(1)
                .getResultList()
                .isEmpty()) {
          skipped.add(id);
        } else {
          children.addAll(plan.children());
        }
      }
      if (!children.isEmpty()) {
        insertChildren.accept(children);
      }
      lockOccurrenceTagWrites(children, plans);
      if (!children.isEmpty()) {
        SqlRecurringTags.insertForChildren(context.em(), children, occurrenceTags, codec::uuid);
      }
      for (RecurringExecutionPlan plan : plans) {
        UUID id = plan.claim().definition().id();
        if (plan.nextFire() == null) {
          if (!archiveExhausted(id)) {
            throw new IllegalStateException("Claimed recurring master disappeared: " + id);
          }
        } else {
          advanceNextFire(id, plan.nextFire());
        }
      }
      return skipped;
    } catch (RuntimeException e) {
      throw context.translateTransientStoreException("commit recurring executions", e);
    }
  }

  /** MySQL acquires its tag guard buckets before copying tags or archiving exhausted masters. */
  protected void lockOccurrenceTagWrites(
      List<JobEntity> children, List<RecurringExecutionPlan> plans) {}

  @Override
  public final boolean cancelRecurringAndArchive(UUID id, ArchiveReason reason) {
    try {
      return archiveAndDelete(List.of(id), reason) > 0;
    } catch (RuntimeException e) {
      throw context.translateTransientStoreException("cancel recurring and archive", e);
    }
  }

  @Override
  public final boolean cancelRecurringJobByBusinessKey(String businessKey) {
    try {
      return cancelRecurringJobsByBusinessKeys(Set.of(businessKey)) > 0;
    } catch (RuntimeException e) {
      throw context.translateTransientStoreException("cancel recurring job by business key", e);
    }
  }

  @Override
  public final int cancelOrphanedRecurringAnnotationJobs(
      Set<String> knownBusinessKeys, Instant nodeStartTime) {
    try {
      String baseSql =
          """
          SELECT r.id FROM scheduler_recurring_job r
          WHERE r.business_key IS NOT NULL AND r.created_at < ?
            AND EXISTS (SELECT 1 FROM scheduler_job_tag t WHERE t.job_id = r.id AND t.tag = ?)
          """;
      String suffix =
          knownBusinessKeys.isEmpty()
              ? ""
              : " AND r.business_key NOT IN ("
                  + String.join(",", Collections.nCopies(knownBusinessKeys.size(), "?"))
                  + ")";
      Query q = NativeQueries.create(context.em(), baseSql + suffix);
      int p = 1;
      q.setParameter(p++, orphanCutoff(nodeStartTime));
      q.setParameter(p++, ANNOTATION_TAG);
      for (String key : knownBusinessKeys) {
        q.setParameter(p++, key);
      }
      List<UUID> candidates = archiveCandidateIds(q.getResultList());
      if (candidates.isEmpty()) {
        return 0;
      }
      lockArchiveCandidates(candidates);
      int total = 0;
      for (int start = 0; start < candidates.size(); start += ARCHIVE_CHUNK_SIZE) {
        List<UUID> chunk =
            candidates.subList(start, Math.min(start + ARCHIVE_CHUNK_SIZE, candidates.size()));
        List<UUID> locked = lockOrphanRows("scheduler_recurring_job", "id", chunk, false);
        if (!locked.isEmpty()) {
          // PostgreSQL needs a new statement snapshot. MySQL needs a locking read at
          // REPEATABLE READ.
          List<UUID> tagged = lockOrphanRows("scheduler_job_tag", "job_id", locked, true);
          if (!tagged.isEmpty()) {
            total += archiveAndDeleteChunk(tagged, ArchiveReason.CANCELED);
          }
        }
      }
      return total;
    } catch (RuntimeException e) {
      throw context.translateTransientStoreException(
          "cancel orphaned recurring annotation jobs", e);
    }
  }

  private List<UUID> lockOrphanRows(String table, String column, List<UUID> ids, boolean checkTag) {
    String placeholders = String.join(",", Collections.nCopies(ids.size(), "?"));
    String where = (checkTag ? "tag = ? AND " : "") + column + " IN (" + placeholders + ")";
    Query query = NativeQueries.create(context.em(), codec.lockSqlWhere(table, where, column));
    int parameter = 1;
    if (checkTag) {
      query.setParameter(parameter++, ANNOTATION_TAG);
    }
    for (UUID id : ids) {
      query.setParameter(parameter++, codec.uuid(id));
    }
    return archiveCandidateIds(query.getResultList());
  }

  @Override
  public final int cancelRecurringJobsByTag(String tag) {
    try {
      String sql =
          "SELECT r.id FROM scheduler_recurring_job r"
              + " JOIN scheduler_job_tag t ON t.job_id = r.id"
              + " WHERE t.tag = ?";
      Query q = NativeQueries.create(context.em(), sql).setParameter(1, tag);
      return archiveAndDelete(archiveCandidateIds(q.getResultList()), ArchiveReason.CANCELED);
    } catch (RuntimeException e) {
      throw context.translateTransientStoreException("cancel recurring jobs by tag", e);
    }
  }

  @Override
  public final int cancelRecurringJobsByBusinessKeys(Set<String> businessKeys) {
    try {
      if (businessKeys.isEmpty()) {
        return 0;
      }
      String placeholders = String.join(",", Collections.nCopies(businessKeys.size(), "?"));
      String sql =
          "SELECT id FROM scheduler_recurring_job WHERE business_key IN (" + placeholders + ")";
      Query q = NativeQueries.create(context.em(), sql);
      int p = 1;
      for (String key : businessKeys) {
        q.setParameter(p++, key);
      }
      return archiveAndDelete(archiveCandidateIds(q.getResultList()), ArchiveReason.CANCELED);
    } catch (RuntimeException e) {
      throw context.translateTransientStoreException("cancel recurring jobs by business keys", e);
    }
  }

  protected Timestamp orphanCutoff(Instant nodeStartTime) {
    return Timestamp.from(nodeStartTime);
  }

  protected List<UUID> archiveCandidateIds(List<?> raw) {
    List<UUID> ids = new ArrayList<>(raw.size());
    for (Object id : raw) {
      ids.add(RowValues.uuidOrNull(id));
    }
    return ids;
  }

  protected final int archiveAndDelete(List<UUID> ids, ArchiveReason reason) {
    if (ids.isEmpty()) {
      return 0;
    }
    lockArchiveCandidates(ids);
    int total = 0;
    for (int start = 0; start < ids.size(); start += ARCHIVE_CHUNK_SIZE) {
      total +=
          archiveAndDeleteChunk(
              ids.subList(start, Math.min(start + ARCHIVE_CHUNK_SIZE, ids.size())), reason);
    }
    return total;
  }

  /** MySQL takes its tag-write guards for all candidates before archiving the first chunk. */
  protected void lockArchiveCandidates(List<UUID> ids) {}

  protected abstract int archiveAndDeleteChunk(List<UUID> ids, ArchiveReason reason);

  protected boolean archiveExhausted(UUID id) {
    return cancelRecurringAndArchive(id, ArchiveReason.EXHAUSTED);
  }

  private void assertClaimCurrent(RecurringClaim claim) {
    if (claim.token() != null
        || NativeQueries.create(context.em(), currentClaimSql)
            .setParameter(1, codec.uuid(claim.definition().id()))
            .setParameter(2, Timestamp.from(claim.definition().nextFire()))
            .getResultList()
            .isEmpty()) {
      throw new RatchetTransientStoreException("Recurring claim is stale");
    }
  }

  @Override
  public final void advanceNextFire(UUID id, Instant nextFire) {
    try {
      String sql = "UPDATE scheduler_recurring_job SET next_fire = ? WHERE id = ?";
      NativeQueries.create(context.em(), sql)
          .setParameter(1, Timestamp.from(nextFire))
          .setParameter(2, codec.uuid(id))
          .executeUpdate();
    } catch (RuntimeException e) {
      throw context.translateTransientStoreException("advance next fire", e);
    }
  }
}
