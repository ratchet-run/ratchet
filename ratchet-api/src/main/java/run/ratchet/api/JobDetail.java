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

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Full read-only view of a job, including bounded execution history and runtime metadata.
 *
 * <p>Returned by {@link JobQueryService#getJobDetail(UUID)}. Execution history and dependant IDs
 * are capped at {@link JobQueryService#DEFAULT_PAGE_LIMIT}; use the paged query methods to walk
 * larger histories or dependency sets. For lightweight list views use {@link JobSummary} instead.
 *
 * @param summary lightweight job summary; never null for a returned detail
 * @param params stored job parameters, or null if none were persisted
 * @param traceContext stored trace context carrier entries, or null if none were persisted
 * @param jobResult serialized job result, or null if the job has not produced one
 * @param resultType fully-qualified result class name, Ratchet's reserved truncation-state
 *     sentinel, or null when no result is available
 * @param executionStartTime while an attempt runs, the time it was claimed; after it completes, the
 *     start time the worker measured; null before the first claim or after a manual retry of a
 *     failed job
 * @param executionEndTime when the current or last execution attempt ended, or null if still
 *     running or unstarted
 * @param executionDurationMs execution duration in milliseconds, or null if unavailable
 * @param queueWaitMs time from when the job was last due to the start of its run, in milliseconds.
 *     It is recorded when the job succeeds, and is null for other jobs, for batch parents, and when
 *     the due time is not known. A pause after the due time is included
 * @param executionHistory bounded execution history for this job; never {@code null}
 * @param progress last reported progress; null if never reported or job state is unavailable. It is
 *     not reset on retry: reportedAt before executionStartTime means an earlier execution. A
 *     continued job keeps the previous run's progress until it reports again. Best effort; the last
 *     interval can be missing, for example after cancellation. Done may exceed total.
 * @param dependantJobIds bounded IDs of jobs that directly depend on this job; never {@code null}
 */
@Incubating
public record JobDetail(
    JobSummary summary,
    Map<String, String> params,
    Map<String, String> traceContext,
    String jobResult,
    String resultType,
    Instant executionStartTime,
    Instant executionEndTime,
    Long executionDurationMs,
    Long queueWaitMs,
    List<ExecutionHistorySummary> executionHistory,
    List<UUID> dependantJobIds,
    @Nullable JobProgress progress) {
  public JobDetail {
    params = params == null ? null : Map.copyOf(params);
    traceContext = traceContext == null ? null : Map.copyOf(traceContext);
    executionHistory = executionHistory == null ? List.of() : List.copyOf(executionHistory);
    dependantJobIds = dependantJobIds == null ? List.of() : List.copyOf(dependantJobIds);
  }
}
