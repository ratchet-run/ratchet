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
package run.ratchet.ri.core;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Collectors;
import org.jboss.logging.Logger;
import run.ratchet.api.BatchPartition;
import run.ratchet.api.ExecutionHistorySummary;
import run.ratchet.api.JobDetail;
import run.ratchet.api.JobFilter;
import run.ratchet.api.JobLogEntry;
import run.ratchet.api.JobPage;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobProgress;
import run.ratchet.api.JobQueryService;
import run.ratchet.api.JobQuerySortField;
import run.ratchet.api.JobStatus;
import run.ratchet.api.JobSummary;
import run.ratchet.api.JobType;
import run.ratchet.api.KeyRule;
import run.ratchet.api.Nullable;
import run.ratchet.api.PartitionSetSummary;
import run.ratchet.api.QueueHealthSnapshot;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.exception.JobAuthorizationException;
import run.ratchet.ri.core.internal.JobProgressWriter;
import run.ratchet.ri.security.CallerPrincipalProvider;
import run.ratchet.ri.security.CallerPrincipalResolution;
import run.ratchet.ri.security.PayloadMasker;
import run.ratchet.spi.CallerPrincipalResolver;
import run.ratchet.spi.JobAuthorizationPolicy;
import run.ratchet.spi.MaskingContext;
import run.ratchet.spi.PayloadSerializer;
import run.ratchet.spi.ProtectedSurface;
import run.ratchet.store.converter.JsonMapColumns;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobMetadata;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.query.JobQueryCursor;
import run.ratchet.store.spi.JobAnalyticsStore;
import run.ratchet.store.spi.JobAuditStore;
import run.ratchet.store.spi.JobCrudStore;
import run.ratchet.store.spi.JobPropertyStore;
import run.ratchet.store.spi.JobQueryStore;
import run.ratchet.store.spi.JobStateStore;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.store.spi.StoredJob;
import run.ratchet.store.spi.StoredRecurringJob;
import run.ratchet.store.util.EncryptionTarget;
import run.ratchet.store.util.PayloadEncryptor;
import run.ratchet.store.util.StoredDataFailure;

/** Default {@link JobQueryService} implementation backed by the store SPI. */
@ApplicationScoped
public class DefaultJobQueryService implements JobQueryService {

  /** Maximum number of results requested by a public paginated query. */
  public static final int MAX_PAGE_SIZE = 1000;

  private static final int MAX_CURSOR_LENGTH = 512;

  // Each property key costs the store one correlated subquery (SQL EXISTS, MongoDB $lookup).
  private static final int MAX_PROPERTY_KEYS = 32;

  private PartitionService partitionService;

  /** Connects partition generation support. */
  @Inject
  public void configurePartitions(PartitionService service) {
    this.partitionService = service;
  }

  private static final Logger log = Logger.getLogger(DefaultJobQueryService.class);
  private final JobStateStore stateStore;
  private final PayloadSerializer serializer;
  private final JobQueryStore queryStore;
  private final JobCrudStore crudStore;
  private final JobAnalyticsStore analyticsStore;
  private final JobAuditStore executionStore;
  private final RecurringJobStore recurringJobStore;
  private final JobAuthorizationPolicy authPolicy;
  private final CallerPrincipalProvider principalProvider;
  private final Clock clock;
  private final boolean maskPayloads;
  private final JobPropertyStore propertyStore;
  private final CallerPrincipalResolver callerPrincipalResolver;

  protected DefaultJobQueryService() {
    this.stateStore = null;
    this.serializer = null;
    this.queryStore = null;
    this.crudStore = null;
    this.analyticsStore = null;
    this.executionStore = null;
    this.recurringJobStore = null;
    this.authPolicy = null;
    this.principalProvider = null;
    this.clock = null;
    this.maskPayloads = false;
    this.propertyStore = null;
    this.callerPrincipalResolver = null;
  }

  public DefaultJobQueryService(
      JobQueryStore queryStore,
      JobCrudStore crudStore,
      JobAnalyticsStore analyticsStore,
      JobAuditStore executionStore,
      RecurringJobStore recurringJobStore,
      JobAuthorizationPolicy authPolicy,
      CallerPrincipalProvider principalProvider) {
    this(
        queryStore,
        crudStore,
        analyticsStore,
        executionStore,
        recurringJobStore,
        authPolicy,
        principalProvider,
        Clock.systemUTC());
  }

  public DefaultJobQueryService(
      JobQueryStore queryStore,
      JobCrudStore crudStore,
      JobAnalyticsStore analyticsStore,
      JobAuditStore executionStore,
      RecurringJobStore recurringJobStore,
      JobAuthorizationPolicy authPolicy,
      CallerPrincipalProvider principalProvider,
      Clock clock) {
    this(
        queryStore,
        crudStore,
        analyticsStore,
        executionStore,
        recurringJobStore,
        authPolicy,
        principalProvider,
        clock,
        null);
  }

  @Inject
  public DefaultJobQueryService(
      Instance<JobQueryStore> queryStore,
      JobCrudStore crudStore,
      Instance<JobAnalyticsStore> analyticsStore,
      Instance<JobAuditStore> executionStore,
      Instance<RecurringJobStore> recurringJobStore,
      Instance<JobPropertyStore> propertyStore,
      Instance<JobStateStore> stateStore,
      PayloadSerializer serializer,
      JobAuthorizationPolicy authPolicy,
      CallerPrincipalProvider principalProvider,
      Clock clock,
      RatchetOptions options) {
    this(
        queryStore.isResolvable() ? queryStore.get() : null,
        crudStore,
        analyticsStore.isResolvable() ? analyticsStore.get() : null,
        executionStore.isResolvable() ? executionStore.get() : null,
        recurringJobStore.isResolvable() ? recurringJobStore.get() : null,
        authPolicy,
        principalProvider,
        clock,
        options,
        propertyStore.isResolvable() ? propertyStore.get() : null,
        stateStore.isResolvable() ? stateStore.get() : null,
        serializer);
  }

  DefaultJobQueryService(
      JobQueryStore queryStore,
      JobCrudStore crudStore,
      JobAnalyticsStore analyticsStore,
      JobAuditStore executionStore,
      RecurringJobStore recurringJobStore,
      JobAuthorizationPolicy authPolicy,
      CallerPrincipalProvider principalProvider,
      Clock clock,
      RatchetOptions options) {
    this(
        queryStore,
        crudStore,
        analyticsStore,
        executionStore,
        recurringJobStore,
        authPolicy,
        principalProvider,
        clock,
        options,
        null,
        null,
        null);
  }

  public DefaultJobQueryService(
      JobQueryStore queryStore,
      JobCrudStore crudStore,
      JobAnalyticsStore analyticsStore,
      JobAuditStore executionStore,
      RecurringJobStore recurringJobStore,
      JobAuthorizationPolicy authPolicy,
      CallerPrincipalProvider principalProvider,
      Clock clock,
      RatchetOptions options,
      JobPropertyStore propertyStore,
      JobStateStore stateStore,
      PayloadSerializer serializer) {
    this.stateStore = stateStore;
    this.serializer = serializer;
    this.queryStore = queryStore;
    this.crudStore = crudStore;
    this.analyticsStore = analyticsStore;
    this.executionStore = executionStore;
    this.recurringJobStore = recurringJobStore;
    this.authPolicy = authPolicy;
    this.principalProvider = principalProvider;
    this.clock = clock;
    this.maskPayloads = options != null && options.security().maskPayloads();
    this.propertyStore = propertyStore;
    this.callerPrincipalResolver = options != null ? options.callerPrincipalResolver() : null;
  }

  /**
   * Builds the per-job masking context: the job's extension properties are fetched only when a
   * context-aware masking policy reads them.
   */
  private MaskingContext maskingContext(UUID jobId) {
    return new MaskingContext(
        jobId,
        () -> propertyStore == null ? Map.of() : propertyStore.getPropertiesByPrefix(jobId, ""));
  }

  private static String extractSortValue(JobMetadata last, JobQuerySortField field) {
    return switch (field) {
      case CREATED_AT -> toInstantString(last.getCreatedAt());
      case SCHEDULED_TIME -> {
        Instant t = last.getScheduledTime();
        if (t == null) t = last.getExecutionStartTime();
        if (t == null) t = last.getCreatedAt();
        yield toInstantString(t);
      }
      case UPDATED_AT -> {
        Instant t = last.getUpdatedAt();
        if (t == null) t = last.getCreatedAt();
        yield toInstantString(t);
      }
      case PRIORITY ->
          String.valueOf(
              last.getPriority() != null
                  ? last.getPriority().persistedCode()
                  : JobPriority.LOWEST.persistedCode());
      case STATUS -> last.getStatus() != null ? last.getStatus().name() : JobStatus.PENDING.name();
    };
  }

  private static String toInstantString(Instant t) {
    return t != null ? t.toString() : Instant.EPOCH.toString();
  }

  @Override
  public JobPage<JobSummary> findJobs(JobFilter filter, int limit, int offset) {
    validatePageRequest(limit, offset);

    validateFilter(filter);
    JobFilter scoped = scopeFilter(filter);

    // A filter that targets ONLY recurring masters has to hit RecurringJobStore — the executable
    // queryStore reads scheduler_job + scheduler_job_queue, which don't hold recurring rows. The
    // scoped filter includes authorization constraints, applied by the store before pagination.
    if (scoped.types() != null
        && scoped.types().size() == 1
        && scoped.types().contains(JobType.RECURRING)) {
      return findRecurringMastersWithFilter(scoped, limit, offset);
    }

    if (queryStore == null) {
      // No JobQueryStore capability: ad-hoc job search/listing is unavailable.
      return new JobPage<>(List.of(), 0L, limit, offset, false, null);
    }

    boolean cursorMode = scoped.cursor() != null && !scoped.cursor().isBlank();
    boolean probeMode = scoped.skipCount() || cursorMode;
    int fetchLimit = probeMode ? limit + 1 : limit;
    List<StoredJob> rows = queryStore.searchStoredJobs(scoped, fetchLimit, offset);

    long total;
    boolean hasMore;
    if (probeMode) {
      hasMore = rows.size() > limit;
      total = -1L;
      if (hasMore) {
        rows = rows.subList(0, limit);
      }
    } else {
      total = queryStore.countJobs(scoped);
      hasMore = (long) offset + rows.size() < total;
    }

    List<JobSummary> items =
        rows.stream()
            .map(
                row ->
                    JobEntityMapper.toSummary(
                        row.metadata(), row.tags(), row instanceof StoredJob.Undecodable))
            .collect(Collectors.toList());

    String nextCursor = null;
    if (hasMore && !rows.isEmpty()) {
      JobMetadata last = rows.get(rows.size() - 1).metadata();
      JobQuerySortField sortField =
          scoped.sortField() != null ? scoped.sortField() : JobQuerySortField.CREATED_AT;
      nextCursor =
          new JobQueryCursor(
                  sortField,
                  scoped.sortAscending(),
                  extractSortValue(last, sortField),
                  last.getId())
              .encode();
    }

    return new JobPage<>(items, total, limit, offset, hasMore, nextCursor);
  }

  @Override
  public Optional<JobDetail> getJobDetail(UUID jobId) {
    Optional<StoredJob> opt = crudStore.findStoredJob(jobId);
    if (opt.isEmpty()) {
      return Optional.empty();
    }
    StoredJob stored = opt.get();
    JobMetadata e = stored.metadata();
    if (authPolicy != null) {
      try {
        authPolicy.checkRead(jobId, currentPrincipal());
      } catch (JobAuthorizationException ex) {
        return Optional.empty();
      }
    }

    List<ExecutionHistorySummary> history =
        executionStore == null
            ? List.of()
            : executionStore.findExecutionsByJobId(jobId, DEFAULT_PAGE_LIMIT, 0).stream()
                .map(JobEntityMapper::toExecutionSummary)
                .collect(Collectors.toList());

    List<UUID> dependantIds =
        crudStore.findDependantMetadata(jobId, DEFAULT_PAGE_LIMIT, 0).stream()
            .map(JobMetadata::getId)
            .collect(Collectors.toList());

    // Read-projection masking: getJobDetail exposes the raw caller-supplied params, the trace
    // context carrier (whose baggage entries can hold caller data), and the serialized job result.
    // When mask-payloads is enabled we redact sensitive entries here before they reach the caller;
    // the durable row is untouched and the summary's target#method stays unmasked. Map masking is
    // key-based and result masking walks the serialized JSON object (a non-object result passes
    // through). Free-text fields such as lastError are out of scope — see
    // RatchetOptions.SecurityOptions#maskPayloads.
    // params arrive already decrypted by the row mapper; trace_context is never encrypted.
    Map<String, String> params = null;
    Map<String, String> traceContext = null;
    String jobResult = null;
    boolean dataUnreadable = stored instanceof StoredJob.Undecodable;
    if (stored instanceof StoredJob.Decoded decoded) {
      JobEntity job = decoded.job();
      params = job.getParams();
      traceContext = job.getTraceContext();
      try {
        jobResult =
            PayloadEncryptor.decryptJsonColumn(
                job.getJobResult(), EncryptionTarget.rowBound(ProtectedSurface.RESULT, e.getId()));
      } catch (RuntimeException failure) {
        StoredDataFailure kind = StoredDataFailure.classify(failure);
        if (kind != StoredDataFailure.UNREADABLE && kind != StoredDataFailure.NEWER_ENVELOPE)
          throw failure;
        dataUnreadable = true;
      }
      if (maskPayloads) {
        MaskingContext context = maskingContext(e.getId());
        params = PayloadMasker.maskParams(params, context);
        traceContext = PayloadMasker.maskParams(traceContext, context);
        jobResult = PayloadMasker.maskPayload(jobResult, context);
      }
    }

    JobDetail detail =
        new JobDetail(
            JobEntityMapper.toSummary(e, stored.tags(), dataUnreadable),
            params,
            traceContext,
            jobResult,
            e.getResultType(),
            e.getExecutionStartTime(),
            e.getExecutionEndTime(),
            e.getExecutionDurationMs(),
            e.getQueueWaitMs(),
            history,
            dependantIds,
            readProgress(jobId));
    return Optional.of(detail);
  }

  private @Nullable JobProgress readProgress(UUID jobId) {
    if (stateStore == null) return null;
    try {
      var state = stateStore.getState(jobId, JobProgressWriter.NAMESPACE);
      if (state.isEmpty()) return null;
      Map<?, ?> value = serializer.deserialize(state.get().json(), Map.class);
      long done = progressNumber(value.get("done"));
      long total = progressNumber(value.get("total"));
      if (!(value.get("reportedAt") instanceof String time)) {
        throw new IllegalArgumentException("Missing progress timestamp");
      }
      return new JobProgress(done, total, Instant.parse(time));
    } catch (Exception failure) {
      log.warnf(failure, "Could not read progress for job %s", jobId);
      return null;
    }
  }

  private static long progressNumber(Object value) {
    if (!(value instanceof Number number))
      throw new IllegalArgumentException("Invalid progress count");
    long count = new BigDecimal(number.toString()).longValueExact();
    if (count < 0) throw new IllegalArgumentException("Negative progress count");
    return count;
  }

  @Override
  public JobPage<ExecutionHistorySummary> getExecutionHistory(UUID jobId, int limit, int offset) {
    if (!canReadAudit(jobId, limit, offset))
      return new JobPage<>(List.of(), 0L, limit, offset, false, null);
    List<ExecutionHistorySummary> items =
        executionStore.findExecutionsByJobId(jobId, limit, offset).stream()
            .map(JobEntityMapper::toExecutionSummary)
            .collect(Collectors.toList());
    long total = executionStore.countExecutionAttempts(jobId);
    boolean hasMore = (long) offset + items.size() < total;
    return new JobPage<>(items, total, limit, offset, hasMore, null);
  }

  private boolean canReadAudit(UUID jobId, int limit, int offset) {
    validatePageRequest(limit, offset);
    try {
      if (authPolicy != null) authPolicy.checkRead(jobId, currentPrincipal());
    } catch (JobAuthorizationException denied) {
      return false;
    }
    return executionStore != null;
  }

  private static Map<String, Object> maskedLogContext(String json, MaskingContext context) {
    String masked = PayloadMasker.maskPayload(json, context);
    if ("***REDACTED***".equals(masked)) return Map.of("ratchet.context", masked);
    return JsonMapColumns.freezeObjectMap(JsonMapColumns.readObjectMap(masked));
  }

  @Override
  public JobPage<JobLogEntry> getJobLogs(UUID jobId, int limit, int offset) {
    if (!canReadAudit(jobId, limit, offset))
      return new JobPage<>(List.of(), 0L, limit, offset, false, null);
    MaskingContext context = maskPayloads ? maskingContext(jobId) : null;
    var rows = executionStore.findLogsByJobId(jobId, limit + 1, offset);
    var items =
        rows.stream()
            .limit(limit)
            .map(
                row ->
                    new JobLogEntry(
                        row.getId(),
                        row.getJobId(),
                        row.getTs(),
                        row.getLevel().name(),
                        row.getMessage(),
                        maskPayloads ? maskedLogContext(row.getMdcJson(), context) : row.getMdc()))
            .toList();
    return new JobPage<>(items, -1L, limit, offset, rows.size() > limit, null);
  }

  @Override
  public QueueHealthSnapshot getQueueHealth() {
    if (analyticsStore == null) {
      // No JobAnalyticsStore capability: queue-health aggregates are unavailable.
      return new QueueHealthSnapshot(
          0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0.0, 0.0, 0L, null, Map.of(), Map.of());
    }
    Instant now = effective().instant();
    Instant stuckThreshold = now.minusSeconds(300);
    Instant since = now.minusSeconds(3600);

    Map<JobType, Long> pendingByType = new EnumMap<>(JobType.class);
    analyticsStore
        .countPendingJobsByTypes()
        .forEach((type, count) -> pendingByType.merge(type.toPublicType(), count, Long::sum));

    Map<JobPriority, Long> pendingByPriority = new EnumMap<>(JobPriority.class);
    pendingByPriority.putAll(analyticsStore.countPendingJobsByPriorities());
    Map<JobStatus, Long> countsByStatus = analyticsStore.countJobsByStatuses();

    return new QueueHealthSnapshot(
        countsByStatus.getOrDefault(JobStatus.PENDING, 0L),
        countsByStatus.getOrDefault(JobStatus.RUNNING, 0L),
        countsByStatus.getOrDefault(JobStatus.FAILED, 0L),
        countsByStatus.getOrDefault(JobStatus.SUCCEEDED, 0L),
        countsByStatus.getOrDefault(JobStatus.CANCELED, 0L),
        countsByStatus.getOrDefault(JobStatus.PAUSED, 0L),
        countsByStatus.getOrDefault(JobStatus.WAITING, 0L),
        analyticsStore.countStuckJobs(stuckThreshold),
        analyticsStore.countReadyJobs(now),
        analyticsStore.getRetryRateStats(since),
        analyticsStore.getAverageProcessingTime(since),
        analyticsStore.getQueueWaitTimePercentile(0.95, since),
        analyticsStore.getOldestPendingJobTime().filter(time -> !time.isAfter(now)).orElse(null),
        pendingByType,
        pendingByPriority);
  }

  @Override
  public JobPage<JobSummary> getDependants(UUID jobId, int limit, int offset) {
    return findJobs(JobFilter.builder().parentJobId(jobId).build(), limit, offset);
  }

  @Override
  public Optional<PartitionSetSummary> getPartitionSet(String key) {
    return partitionService == null ? Optional.empty() : partitionService.getPartitionSet(key);
  }

  @Override
  public JobPage<BatchPartition> getBatchPartitions(String key, int limit, int offset) {
    validatePageRequest(limit, offset);
    return partitionService == null
        ? new JobPage<>(List.of(), 0, limit, offset, false, null)
        : partitionService.getBatchPartitions(key, limit, offset);
  }

  @Override
  public JobPage<JobSummary> getBatchChildren(UUID batchParentId, int limit, int offset) {
    return findJobs(
        JobFilter.builder().parentJobId(batchParentId).types(JobType.BATCH).build(), limit, offset);
  }

  @Override
  public JobPage<JobSummary> getRecurringMasters(int limit, int offset) {
    validatePageRequest(limit, offset);
    // Run the public listing through the same scoped-filter pipeline as findJobs so any
    // principal-scoping injected by JobAuthorizationPolicy.filterForPrincipal is applied here
    // too — without this, getRecurringMasters would bypass cross-tenant visibility constraints.
    JobFilter scoped = scopeFilter(JobFilter.builder().types(JobType.RECURRING).build());
    return findRecurringMastersWithFilter(scoped, limit, offset);
  }

  private JobPage<JobSummary> findRecurringMastersWithFilter(
      JobFilter scoped, int limit, int offset) {
    if (recurringJobStore == null) {
      return new JobPage<>(List.<JobSummary>of(), 0L, limit, offset, false, null);
    }
    boolean cursorMode = scoped.cursor() != null && !scoped.cursor().isBlank();
    boolean probe = scoped.skipCount() || cursorMode;
    List<StoredRecurringJob> rows =
        recurringJobStore.searchStoredRecurring(
            scoped, probe ? Math.addExact(limit, 1) : limit, offset);
    long total = probe ? -1L : recurringJobStore.countRecurring(scoped);
    boolean more = probe ? rows.size() > limit : (long) offset + rows.size() < total;
    if (rows.size() > limit) rows = rows.subList(0, limit);
    List<JobSummary> page = rows.stream().map(DefaultJobQueryService::toRecurringSummary).toList();
    String cursor = null;
    if (more && !rows.isEmpty()) {
      var last = rows.get(rows.size() - 1).metadata();
      JobQuerySortField field =
          scoped.sortField() == null ? JobQuerySortField.CREATED_AT : scoped.sortField();
      String value =
          switch (field) {
            case CREATED_AT, UPDATED_AT -> toInstantString(last.createdAt());
            case SCHEDULED_TIME -> toInstantString(last.nextFire());
            case PRIORITY -> Integer.toString(last.priority());
            case STATUS -> last.paused() ? JobStatus.PAUSED.name() : JobStatus.PENDING.name();
          };
      cursor = new JobQueryCursor(field, scoped.sortAscending(), value, last.id()).encode();
    }
    return new JobPage<>(page, total, limit, offset, more, cursor);
  }

  private static JobSummary toRecurringSummary(StoredRecurringJob row) {
    var def = row.metadata();
    JobPayload payload =
        row instanceof StoredRecurringJob.Decoded decoded ? decoded.definition().payload() : null;
    return new JobSummary(
        def.id(),
        def.paused() ? JobStatus.PAUSED : JobStatus.PENDING,
        JobType.RECURRING,
        JobPriorityMapper.fromPersistedCode(def.priority()),
        def.businessKey(),
        /* idempotencyKey */ null,
        payload != null ? payload.target() : null,
        payload != null ? payload.method() : null,
        List.of(),
        def.resourceName(),
        /* pickedBy */ null,
        def.createdAt(),
        def.nextFire(),
        def.createdAt(),
        def.callerPrincipal(),
        /* lastError */ null,
        /* attempts */ 0,
        def.maxRetries(),
        /* dependsOn */ null,
        row instanceof StoredRecurringJob.Undecodable);
  }

  private static void validatePageRequest(int limit, int offset) {
    if (limit < 1) {
      throw new IllegalArgumentException("limit must be at least 1");
    }
    if (limit > MAX_PAGE_SIZE) {
      throw new IllegalArgumentException("limit must be at most 1000");
    }
    if (offset < 0) {
      throw new IllegalArgumentException("offset must be non-negative");
    }
  }

  private static void validateFilter(JobFilter callerFilter) {
    if (callerFilter == null) {
      return;
    }
    if (callerFilter.tags() != null && callerFilter.tags().size() > MAX_PAGE_SIZE) {
      throw new IllegalArgumentException("filter must have at most 1000 tags");
    }
    if (callerFilter.propertyFilters() != null) {
      if (callerFilter.propertyFilters().size() > MAX_PROPERTY_KEYS) {
        throw new IllegalArgumentException("filter must have at most 32 property keys");
      }
      for (var values : callerFilter.propertyFilters().values()) {
        if (values != null && values.size() > MAX_PAGE_SIZE) {
          throw new IllegalArgumentException("each property key must have at most 1000 values");
        }
      }
    }
    if (callerFilter.cursor() != null && callerFilter.cursor().length() > MAX_CURSOR_LENGTH) {
      throw new IllegalArgumentException("cursor must be at most 512 characters");
    }
  }

  private JobFilter scopeFilter(JobFilter filter) {
    JobFilter original = filter != null ? normalizeFilter(filter) : JobFilter.builder().build();
    requirePropertyCapability(original);
    if (authPolicy == null) {
      return original;
    }
    JobFilter scoped = authPolicy.filterForPrincipal(original, currentPrincipal());
    if (scoped == null) {
      throw new IllegalStateException(
          "JobAuthorizationPolicy "
              + authPolicy.getClass().getName()
              + ".filterForPrincipal returned null; it must return a filter"
              + " (return the input unchanged for permit-all)");
    }
    requirePropertyCapability(scoped);
    return scoped == original ? original : normalizeFilter(scoped);
  }

  private static JobFilter normalizeFilter(JobFilter filter) {
    var tagged = filter.withNormalizedTags();
    String businessKey = KeyRule.BUSINESS_KEY.normalizeForLookup(filter.businessKey());
    String idempotencyKey = KeyRule.IDEMPOTENCY_KEY.normalizeForLookup(filter.idempotencyKey());
    String resource = KeyRule.RESOURCE_NAME.normalizeForLookup(filter.resourceName());
    String node = filter.pickedBy();
    if (node != null && !node.isBlank()) node = KeyRule.NODE_ID.normalizeForLookup(node);
    if (Objects.equals(businessKey, filter.businessKey())
        && Objects.equals(idempotencyKey, filter.idempotencyKey())
        && Objects.equals(resource, filter.resourceName())
        && Objects.equals(node, filter.pickedBy())) return tagged;
    return tagged.toBuilder()
        .businessKey(businessKey)
        .idempotencyKey(idempotencyKey)
        .resourceName(resource)
        .pickedBy(node)
        .build();
  }

  private void requirePropertyCapability(JobFilter filter) {
    if (propertyStore == null
        && filter.propertyFilters() != null
        && !filter.propertyFilters().isEmpty()) {
      throw new UnsupportedOperationException(
          "Property filters require a store advertising JobPropertyStore");
    }
  }

  private String currentPrincipal() {
    return CallerPrincipalResolution.resolve(callerPrincipalResolver, principalProvider)
        .orElse(null);
  }

  private Clock effective() {
    return clock != null ? clock : Clock.systemUTC();
  }
}
