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
package run.ratchet.tck.store.clocked;

import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import run.ratchet.api.JobFilter;
import run.ratchet.api.JobQuerySortField;
import run.ratchet.api.JobStatus;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.query.JobQueryCursor;

/** Bounded live-only recovery selection performed under the store monitor. */
final class FailedJobSelection {
  private FailedJobSelection() {}

  static List<JobEntity> select(Collection<JobEntity> rows, JobFilter filter, int limit) {
    Comparator<JobEntity> order =
        switch (filter.sortField() == null ? JobQuerySortField.CREATED_AT : filter.sortField()) {
          case CREATED_AT -> Comparator.comparing(JobEntity::getCreatedAt);
          case UPDATED_AT -> Comparator.comparing(JobEntity::getUpdatedAt);
          case SCHEDULED_TIME -> Comparator.comparing(FailedJobSelection::terminalSchedule);
          case PRIORITY -> Comparator.comparingInt(row -> row.getPriority().persistedCode());
          case STATUS -> Comparator.comparing(row -> row.getStatus().name());
        };
    if (!filter.sortAscending()) order = order.reversed();
    var cursor = cursor(filter);
    return rows.stream()
        .filter(row -> matches(row, filter))
        .filter(row -> cursor == null || after(row, cursor))
        .sorted(order.thenComparing(row -> row.getId().toString()))
        .limit(limit)
        .toList();
  }

  private static Seek cursor(JobFilter filter) {
    if (filter.cursor() == null) return null;
    try {
      var cursor = JobQueryCursor.decode(filter.cursor());
      if (!cursor.matchesFilterSort(filter)) return null;
      Object value =
          switch (cursor.sortField()) {
            case CREATED_AT, UPDATED_AT, SCHEDULED_TIME -> Instant.parse(cursor.sortValue());
            case PRIORITY -> Integer.parseInt(cursor.sortValue());
            case STATUS -> cursor.sortValue();
          };
      return new Seek(cursor, value);
    } catch (IllegalArgumentException | DateTimeParseException ignored) {
      return null;
    }
  }

  private static boolean after(JobEntity row, Seek seek) {
    JobQueryCursor cursor = seek.cursor();
    Object value = seek.value();
    int order =
        switch (cursor.sortField()) {
          case CREATED_AT -> row.getCreatedAt().compareTo((Instant) value);
          case UPDATED_AT -> row.getUpdatedAt().compareTo((Instant) value);
          case SCHEDULED_TIME -> terminalSchedule(row).compareTo((Instant) value);
          case PRIORITY -> Integer.compare(row.getPriority().persistedCode(), (Integer) value);
          case STATUS -> row.getStatus().name().compareTo((String) value);
        };
    if (order == 0) return row.getId().toString().compareTo(cursor.jobId().toString()) > 0;
    return cursor.sortAscending() ? order > 0 : order < 0;
  }

  private static Instant terminalSchedule(JobEntity row) {
    return row.getExecutionStartTime() == null ? row.getCreatedAt() : row.getExecutionStartTime();
  }

  private record Seek(JobQueryCursor cursor, Object value) {}

  private static boolean matches(JobEntity row, JobFilter f) {
    return row.getStatus() == JobStatus.FAILED
        && row.getJobType() != JobExecutionType.BATCH_PARENT
        && row.getJobType() != JobExecutionType.BATCH_CHILD
        && (f.types() == null || f.types().contains(row.getPublicJobType()))
        && (f.priorities() == null || f.priorities().contains(row.getPriority()))
        && textMatches(f.businessKey(), row.getBusinessKey())
        && textMatches(f.idempotencyKey(), row.getIdempotencyKey())
        && textMatches(f.targetClass(), row.getTargetClass())
        && textMatches(f.callerPrincipal(), row.getCallerPrincipal())
        && textMatches(f.pickedBy(), row.getPickedBy())
        && textMatches(f.resourceName(), row.getResourceName())
        && textMatches(
            f.traceCorrelationId(),
            row.getTraceContext() == null ? null : row.getTraceContext().get("traceparent"))
        && (f.parentJobId() == null || f.parentJobId().equals(row.getDependsOn()))
        && (f.tags() == null
            || f.tags().isEmpty()
            || row.getTags() != null && row.getTags().stream().anyMatch(f.tags()::contains))
        && (f.propertyFilters() == null || f.propertyFilters().isEmpty())
        && inRange(row.getCreatedAt(), f.createdAfter(), f.createdBefore())
        && inRange(row.getScheduledTime(), f.scheduledAfter(), f.scheduledBefore())
        && inRange(row.getUpdatedAt(), f.updatedAfter(), null);
  }

  private static boolean textMatches(String expected, String actual) {
    return expected == null || expected.isEmpty() || Objects.equals(actual, expected);
  }

  private static boolean inRange(Instant value, Instant from, Instant until) {
    return (from == null || value != null && !value.isBefore(from))
        && (until == null || value != null && value.isBefore(until));
  }
}
