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
package run.ratchet.api;

import java.io.Serial;
import java.io.Serializable;
import java.time.Instant;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * Immutable filter criteria for {@link JobQueryService} queries.
 *
 * <p>All fields are optional; null means "no constraint on this field." Construct via {@link
 * #builder()}. For nonblank keys, the query service applies the same whitespace handling as
 * submission: it trims business keys, idempotency keys and resource names with {@link
 * String#trim()} and strips executor node IDs with {@link String#strip()}. Key matching preserves
 * case.
 *
 * <pre>{@code
 * JobFilter filter = JobFilter.builder()
 *     .statuses(JobStatus.PENDING, JobStatus.FAILED)
 *     .types(JobType.SINGLE)
 *     .tags("billing")
 *     .createdAfter(Instant.now().minus(7, ChronoUnit.DAYS))
 *     .build();
 * }</pre>
 *
 * @param statuses allowed job statuses, or null for all statuses
 * @param types allowed job types, or null for all types
 * @param priorities allowed priorities, or null for all priorities
 * @param businessKey exact business key to match, or null for no business-key filter. Searches job
 *     rows, including finished jobs. Recurring masters are visible only when types is exactly
 *     RECURRING, which reads the recurring store. Other searches need the query capability and
 *     return no matches without it. To ask whether a key is held now, use {@link
 *     BusinessKeyLookup#findBusinessKeyHolder}.
 * @param idempotencyKey exact idempotency key to match, or null for no idempotency-key filter.
 *     Searches live jobs only. For archived and purged jobs, use {@link
 *     JobSchedulerService#findIdempotencyKeyHolder}.
 * @param tags tags that must be present according to the store's tag-match semantics, or null for
 *     no tag filter
 * @param targetClass exact payload target class name to match, or null for no target filter
 * @param callerPrincipal submitting principal to match, or null for no principal filter
 * @param pickedBy executor node currently owning the job, or null for no owner filter
 * @param resourceName resource permit name to match, or null for no resource filter
 * @param traceCorrelationId trace correlation identifier to match, or null for no trace filter
 * @param parentJobId parent or dependency job id to match, or null for no parent filter
 * @param createdAfter lower bound for creation time, inclusive when supported by the store
 * @param createdBefore upper bound for creation time, inclusive when supported by the store
 * @param scheduledAfter lower bound for scheduled time, inclusive when supported by the store
 * @param scheduledBefore upper bound for scheduled time, inclusive when supported by the store
 * @param updatedAfter lower bound for update time, inclusive when supported by the store
 * @param sortField field used for result ordering; defaults to {@link JobQuerySortField#CREATED_AT}
 * @param sortAscending true for ascending order, false for descending order
 * @param skipCount true to skip the total-count query and return {@code -1} as total count
 * @param includeArchived true to include archived jobs when the backing store supports archives.
 *     Stores skip the archive branch whenever callerPrincipal, tags, propertyFilters,
 *     idempotencyKey, pickedBy, resourceName or traceCorrelationId constrains the query (non-empty
 *     strings or collections/maps). Archived rows do not keep these fields, so skipping the archive
 *     prevents returning rows to which the constraint, including an authorization scope, cannot be
 *     applied.
 * @param cursor opaque keyset-pagination cursor, or null to use offset-based pagination
 * @param propertyFilters per-key extension-property constraints, or null for no property filter.
 *     Each entry matches jobs that carry a {@code scheduler_job_properties} row whose key equals
 *     the map key and whose value is one of the entry's values (IN semantics); multiple entries
 *     combine with AND. Requires a store advertising the {@code JobPropertyStore} capability to
 *     have written the rows. The query service throws {@link UnsupportedOperationException} for
 *     non-empty property filters when that capability is absent. A non-empty propertyFilters map
 *     skips the archive branch, as do constraints on callerPrincipal, tags, idempotencyKey,
 *     pickedBy, resourceName or traceCorrelationId: archived rows do not keep these fields, so the
 *     constraints cannot be applied there.
 * @since 0.1
 */
@Incubating
public record JobFilter(
    Set<JobStatus> statuses,
    Set<JobType> types,
    Set<JobPriority> priorities,
    String businessKey,
    String idempotencyKey,
    Set<String> tags,
    String targetClass,
    String callerPrincipal,
    String pickedBy,
    String resourceName,
    String traceCorrelationId,
    UUID parentJobId,
    Instant createdAfter,
    Instant createdBefore,
    Instant scheduledAfter,
    Instant scheduledBefore,
    Instant updatedAfter,
    JobQuerySortField sortField,
    boolean sortAscending,
    boolean skipCount,
    boolean includeArchived,
    String cursor,
    Map<String, Set<String>> propertyFilters)
    implements Serializable {

  @Serial private static final long serialVersionUID = 1L;

  public JobFilter {
    statuses = copyOrNull(statuses);
    types = copyOrNull(types);
    priorities = copyOrNull(priorities);
    tags = copyOrNull(tags);
    propertyFilters = copyPropertyFiltersOrNull(propertyFilters);
  }

  public static Builder builder() {
    return new Builder();
  }

  /**
   * Returns this filter with its tags normalized for an application-facing lookup. All other
   * criteria are preserved.
   *
   * @return this filter if its tags are already normalized, or a copy with normalized tags
   */
  public JobFilter withNormalizedTags() {
    if (tags == null || tags.isEmpty()) {
      return this;
    }
    Set<String> normalized = new HashSet<>();
    for (String tag : tags) {
      normalized.add(KeyRule.TAG.normalizeForLookup(tag));
    }
    return tags.equals(normalized) ? this : toBuilder().tags(normalized).build();
  }

  private static <T> Set<T> copyOrNull(Set<T> values) {
    return values == null ? null : Collections.unmodifiableSet(new HashSet<>(values));
  }

  private static Map<String, Set<String>> copyPropertyFiltersOrNull(
      Map<String, Set<String>> values) {
    if (values == null) {
      return null;
    }
    Map<String, Set<String>> copy = new LinkedHashMap<>();
    values.forEach((key, allowed) -> copy.put(key, copyOrNull(allowed)));
    return Collections.unmodifiableMap(copy);
  }

  /**
   * Returns a {@link Builder} pre-populated with every field of this filter. Safe to use in {@link
   * run.ratchet.spi.JobAuthorizationPolicy#filterForPrincipal} implementations so that injecting a
   * single field (e.g. {@code callerPrincipal}) does not silently discard the caller's original
   * filter criteria:
   *
   * <pre>{@code
   * return filter.toBuilder().callerPrincipal(principal).build();
   * }</pre>
   */
  public Builder toBuilder() {
    Builder b = new Builder();
    b.statuses = this.statuses;
    b.types = this.types;
    b.priorities = this.priorities;
    b.businessKey = this.businessKey;
    b.idempotencyKey = this.idempotencyKey;
    b.tags = this.tags;
    b.targetClass = this.targetClass;
    b.callerPrincipal = this.callerPrincipal;
    b.pickedBy = this.pickedBy;
    b.resourceName = this.resourceName;
    b.traceCorrelationId = this.traceCorrelationId;
    b.parentJobId = this.parentJobId;
    b.createdAfter = this.createdAfter;
    b.createdBefore = this.createdBefore;
    b.scheduledAfter = this.scheduledAfter;
    b.scheduledBefore = this.scheduledBefore;
    b.updatedAfter = this.updatedAfter;
    b.sortField = this.sortField;
    b.sortAscending = this.sortAscending;
    b.skipCount = this.skipCount;
    b.includeArchived = this.includeArchived;
    b.cursor = this.cursor;
    b.propertyFilters = this.propertyFilters == null ? null : new HashMap<>(this.propertyFilters);
    return b;
  }

  public static final class Builder {

    private Set<JobStatus> statuses;
    private Set<JobType> types;
    private Set<JobPriority> priorities;
    private String businessKey;
    private String idempotencyKey;
    private Set<String> tags;
    private String targetClass;
    private String callerPrincipal;
    private String pickedBy;
    private String resourceName;
    private String traceCorrelationId;
    private UUID parentJobId;
    private Instant createdAfter;
    private Instant createdBefore;
    private Instant scheduledAfter;
    private Instant scheduledBefore;
    private Instant updatedAfter;
    private JobQuerySortField sortField = JobQuerySortField.CREATED_AT;
    private boolean sortAscending = false;
    private boolean skipCount = false;
    private boolean includeArchived = false;
    private String cursor;
    private Map<String, Set<String>> propertyFilters;

    private Builder() {}

    public Builder statuses(JobStatus... values) {
      if (values.length == 0) {
        return this;
      }
      this.statuses = Collections.unmodifiableSet(EnumSet.copyOf(Set.of(values)));
      return this;
    }

    public Builder statuses(Set<JobStatus> values) {
      this.statuses = copyOrNull(values);
      return this;
    }

    public Builder types(JobType... values) {
      if (values.length == 0) {
        return this;
      }
      this.types = Collections.unmodifiableSet(EnumSet.copyOf(Set.of(values)));
      return this;
    }

    public Builder types(Set<JobType> values) {
      this.types = copyOrNull(values);
      return this;
    }

    public Builder priorities(JobPriority... values) {
      if (values.length == 0) {
        return this;
      }
      this.priorities = Collections.unmodifiableSet(EnumSet.copyOf(Set.of(values)));
      return this;
    }

    public Builder priorities(Set<JobPriority> values) {
      this.priorities = copyOrNull(values);
      return this;
    }

    /**
     * Searches job rows, including finished jobs. Recurring masters are visible only when types is
     * exactly RECURRING, which reads the recurring store. Other searches need the query capability
     * and return no matches without it. To ask whether a key is held now, use {@link
     * BusinessKeyLookup#findBusinessKeyHolder}.
     */
    public Builder businessKey(String businessKey) {
      this.businessKey = businessKey;
      return this;
    }

    /**
     * Searches live jobs only and skips the archive. For archived and purged jobs, use {@link
     * JobSchedulerService#findIdempotencyKeyHolder}.
     */
    public Builder idempotencyKey(String idempotencyKey) {
      this.idempotencyKey = idempotencyKey;
      return this;
    }

    public Builder tags(String... values) {
      if (values.length == 0) {
        return this;
      }
      // Multiple tags use any-tag (OR) semantics in store queries.
      this.tags = Collections.unmodifiableSet(new HashSet<>(Set.of(values)));
      return this;
    }

    public Builder tags(Set<String> values) {
      // Multiple tags use any-tag (OR) semantics in store queries.
      this.tags = copyOrNull(values);
      return this;
    }

    public Builder targetClass(String targetClass) {
      this.targetClass = targetClass;
      return this;
    }

    public Builder callerPrincipal(String callerPrincipal) {
      this.callerPrincipal = callerPrincipal;
      return this;
    }

    public Builder pickedBy(String pickedBy) {
      this.pickedBy = pickedBy;
      return this;
    }

    public Builder resourceName(String resourceName) {
      this.resourceName = resourceName;
      return this;
    }

    public Builder traceCorrelationId(String traceCorrelationId) {
      this.traceCorrelationId = traceCorrelationId;
      return this;
    }

    public Builder parentJobId(UUID parentJobId) {
      this.parentJobId = parentJobId;
      return this;
    }

    public Builder createdAfter(Instant createdAfter) {
      this.createdAfter = createdAfter;
      return this;
    }

    public Builder createdBefore(Instant createdBefore) {
      this.createdBefore = createdBefore;
      return this;
    }

    public Builder scheduledAfter(Instant scheduledAfter) {
      this.scheduledAfter = scheduledAfter;
      return this;
    }

    public Builder scheduledBefore(Instant scheduledBefore) {
      this.scheduledBefore = scheduledBefore;
      return this;
    }

    public Builder updatedAfter(Instant updatedAfter) {
      this.updatedAfter = updatedAfter;
      return this;
    }

    public Builder sortField(JobQuerySortField sortField) {
      this.sortField = sortField;
      return this;
    }

    public Builder sortAscending(boolean sortAscending) {
      this.sortAscending = sortAscending;
      return this;
    }

    public Builder skipCount(boolean skipCount) {
      this.skipCount = skipCount;
      return this;
    }

    public Builder includeArchived(boolean includeArchived) {
      this.includeArchived = includeArchived;
      return this;
    }

    public Builder cursor(String cursor) {
      this.cursor = cursor;
      return this;
    }

    /**
     * Requires an extension property with the exact key and value. Repeated calls for different
     * keys combine with AND; a repeated call for the same key replaces the earlier constraint.
     */
    public Builder propertyEquals(String key, String value) {
      return propertyIn(key, Set.of(value));
    }

    /**
     * Requires an extension property with the exact key and any of the given values (IN semantics).
     * Repeated calls for different keys combine with AND; a repeated call for the same key replaces
     * the earlier constraint.
     */
    public Builder propertyIn(String key, Collection<String> values) {
      if (key == null || key.isBlank()) {
        throw new IllegalArgumentException("property key must not be null or blank");
      }
      if (values == null || values.isEmpty()) {
        throw new IllegalArgumentException("property values must not be null or empty");
      }
      if (this.propertyFilters == null) {
        this.propertyFilters = new LinkedHashMap<>();
      }
      this.propertyFilters.put(key, Set.copyOf(values));
      return this;
    }

    public JobFilter build() {
      return new JobFilter(
          statuses,
          types,
          priorities,
          businessKey,
          idempotencyKey,
          tags,
          targetClass,
          callerPrincipal,
          pickedBy,
          resourceName,
          traceCorrelationId,
          parentJobId,
          createdAfter,
          createdBefore,
          scheduledAfter,
          scheduledBefore,
          updatedAfter,
          sortField,
          sortAscending,
          skipCount,
          includeArchived,
          cursor,
          propertyFilters);
    }
  }
}
