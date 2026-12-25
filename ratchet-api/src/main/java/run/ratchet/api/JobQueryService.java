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

import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Read-only query API for job scheduler state, intended for dashboards, CLIs, and admin tooling.
 *
 * <p>This interface is separate from {@link JobSchedulerService}, which is write-only. Callers that
 * only need to observe job state should depend only on this interface.
 *
 * <p>Authorization: implementations apply the configured {@code JobAuthorizationPolicy} to {@link
 * #getJobDetail(UUID)}. Denied detail reads are reported as {@link Optional#empty()}, the same as a
 * missing job. For list and relationship queries, the caller's principal is available to filter or
 * redact results, but per-row enforcement is not mandated by this contract.
 *
 * <p><b>Transaction attribute:</b> query operations are read-only. Implementations SHOULD avoid
 * opening a transaction for simple reads, but MAY use a read-only store transaction when the
 * backing store requires one for repeatable pagination, lazy hydration, or authorization checks.
 * Unlike {@link JobSchedulerService}, this incubating query API does not define Jakarta
 * Transactions attributes per method.
 *
 * @since 0.1
 */
@Incubating
public interface JobQueryService {
  /**
   * Returns durable set metadata. Authorization may refer to an archived latest batch id. Denied
   * reads return empty, as for an unknown key.
   */
  @Incubating
  Optional<PartitionSetSummary> getPartitionSet(String partitionKey);

  /**
   * Pages partitions in index order without sealing or changing their state. Denied reads return an
   * empty page, as for an unknown key.
   */
  @Incubating
  JobPage<BatchPartition> getBatchPartitions(String partitionKey, int limit, int offset);

  /** Default page size used by convenience query methods that do not accept a limit parameter. */
  int DEFAULT_PAGE_LIMIT = 100;

  /**
   * Returns a paginated list of jobs matching the given filter.
   *
   * <p>Caller filters may contain at most 1000 tags, at most 32 property keys with at most 1000
   * values each, and a cursor of at most 512 characters. Authorization-policy constraints are
   * trusted.
   *
   * @param filter filter criteria; use {@link JobFilter#builder()} to construct
   * @param limit maximum number of results to return, from 1 to 1000
   * @param offset zero-based index of the first result; deep offsets can degrade on some stores, so
   *     production callers should prefer {@link JobFilter.Builder#cursor(String)} for deep
   *     pagination
   * @throws IllegalArgumentException if the caller filter exceeds the tag, property-value, or
   *     cursor limits
   * @return a page of matching job summaries
   * @throws IllegalArgumentException if limit is outside 1 to 1000 or offset is negative
   */
  JobPage<JobSummary> findJobs(JobFilter filter, int limit, int offset);

  /**
   * Returns the full detail view for a single job, including execution history and dependants.
   *
   * @param jobId the job id
   * @return the job detail, or empty if the job does not exist or the caller lacks read access
   */
  Optional<JobDetail> getJobDetail(UUID jobId);

  /**
   * Returns the first page of execution attempts recorded for the given job, ordered by attempt
   * number ascending.
   *
   * @param jobId the job id
   * @return execution history; empty list if the job has never been executed or does not exist
   */
  default List<ExecutionHistorySummary> getExecutionHistory(UUID jobId) {
    return getExecutionHistory(jobId, DEFAULT_PAGE_LIMIT, 0).items();
  }

  /**
   * Returns a page of execution attempts recorded for the given job, ordered by attempt number
   * ascending.
   *
   * @param jobId the job id
   * @param limit maximum number of results to return, from 1 to 1000
   * @param offset zero-based index of the first result
   * @return execution history page; empty if the job has never been executed or does not exist
   * @throws IllegalArgumentException if limit is outside 1 to 1000 or offset is negative
   */
  JobPage<ExecutionHistorySummary> getExecutionHistory(UUID jobId, int limit, int offset);

  /**
   * Returns saved lines by time and then log id. A denied read or missing audit store gives an
   * empty page. Use hasMore to continue. The total is -1 when unknown.
   *
   * <p>When maskPayloads is on, the payload policy masks sensitive fields in the diagnostic context
   * (MDC), including nested fields. Messages are free text and are never masked.
   *
   * @throws IllegalArgumentException if limit is outside 1 to 1000 or offset is negative
   */
  JobPage<JobLogEntry> getJobLogs(UUID jobId, int limit, int offset);

  /**
   * Returns a point-in-time snapshot of queue health metrics.
   *
   * <p>The snapshot aggregates counts from the backing store as best-effort reads and is not
   * transactionally consistent across all fields.
   *
   * @throws run.ratchet.api.exception.RatchetTransientStoreException if the backing store is
   *     temporarily unavailable
   */
  QueueHealthSnapshot getQueueHealth();

  /**
   * Returns the first page of jobs whose {@code dependsOn} field points at the given parent.
   *
   * @param jobId the parent job id
   * @return direct dependants; empty list if none
   */
  default List<JobSummary> getDependants(UUID jobId) {
    return getDependants(jobId, DEFAULT_PAGE_LIMIT, 0).items();
  }

  /**
   * Returns a page of jobs whose {@code dependsOn} field points at the given parent.
   *
   * @param jobId the parent job id
   * @param limit maximum number of results to return, from 1 to 1000
   * @param offset zero-based index of the first result
   * @return direct dependants page; empty list if none
   * @throws IllegalArgumentException if limit is outside 1 to 1000 or offset is negative
   */
  JobPage<JobSummary> getDependants(UUID jobId, int limit, int offset);

  /**
   * Returns the first page of child jobs for the given batch parent.
   *
   * <p>This convenience overload returns a {@link JobPage} so callers can inspect pagination
   * metadata. Use {@code getBatchChildren(id).items()} when only the child list is needed.
   *
   * @param batchParentId the batch parent job id
   * @return batch children page; empty if none or if the job is not a batch parent
   */
  default JobPage<JobSummary> getBatchChildren(UUID batchParentId) {
    return getBatchChildren(batchParentId, DEFAULT_PAGE_LIMIT, 0);
  }

  /**
   * Returns a page of child jobs for the given batch parent.
   *
   * @param batchParentId the batch parent job id
   * @param limit maximum number of results to return, from 1 to 1000
   * @param offset zero-based index of the first result
   * @return batch children page; empty if none or if the job is not a batch parent
   * @throws IllegalArgumentException if limit is outside 1 to 1000 or offset is negative
   */
  JobPage<JobSummary> getBatchChildren(UUID batchParentId, int limit, int offset);

  /**
   * Returns the first page of active recurring job master records.
   *
   * @return recurring masters page; empty if none are scheduled
   */
  default JobPage<JobSummary> getRecurringMasters() {
    return getRecurringMasters(DEFAULT_PAGE_LIMIT, 0);
  }

  /**
   * Returns a page of active recurring job master records.
   *
   * @param limit maximum number of results to return, from 1 to 1000
   * @param offset zero-based index of the first result
   * @return recurring masters page; empty if none are scheduled
   * @throws IllegalArgumentException if limit is outside 1 to 1000 or offset is negative
   */
  JobPage<JobSummary> getRecurringMasters(int limit, int offset);
}
