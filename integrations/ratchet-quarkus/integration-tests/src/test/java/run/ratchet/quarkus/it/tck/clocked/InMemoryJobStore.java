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
package run.ratchet.quarkus.it.tck.clocked;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Alternative;
import jakarta.inject.Inject;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Predicate;
import run.ratchet.api.JobFilter;
import run.ratchet.api.JobStatus;
import run.ratchet.api.NodeTagFilter;
import run.ratchet.store.spi.ArchivedRecurringJob;
import run.ratchet.store.spi.RecurringClaimScan;
import run.ratchet.store.spi.RecurringExecutionPlan;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.store.spi.RecurringScanPosition;
import run.ratchet.store.spi.StoredRecurringJob;

/** Quarkus clocked TCK store with the recurring-store support needed during Quarkus boot. */
@ApplicationScoped
@Alternative
public class InMemoryJobStore extends run.ratchet.tck.store.clocked.InMemoryJobStore
    implements RecurringJobStore {

  private final Map<UUID, RecurringJobDefinition> recurringJobs = new HashMap<>();
  private final Map<String, UUID> recurringBusinessKeys = new HashMap<>();
  private final Map<UUID, Set<String>> recurringTags = new HashMap<>();

  protected InMemoryJobStore() {
    super();
  }

  @Inject
  public InMemoryJobStore(Clock clock) {
    super(clock);
  }

  @Override
  public synchronized Map<UUID, JobStatus> findStatusesByIds(Collection<UUID> ids) {
    return super.findStatusesByIds(ids);
  }

  @Override
  public synchronized void reset() {
    super.reset();
    recurringJobs.clear();
    recurringTags.clear();
    recurringBusinessKeys.clear();
  }

  @Override
  public synchronized void insertTags(UUID jobId, List<String> tags) {
    super.insertTags(jobId, tags);
    if (recurringJobs.containsKey(jobId)) {
      recurringTags.computeIfAbsent(jobId, id -> new HashSet<>()).addAll(tags);
    }
  }

  @Override
  public synchronized RecurringClaimScan claimRecurringExecutions(
      int limit,
      String nodeId,
      NodeTagFilter tagFilter,
      Set<String> annotationKeys,
      RecurringScanPosition resumeAfter,
      Predicate<RecurringJobDefinition> accept) {
    return new RecurringClaimScan(List.of(), List.of(), null);
  }

  @Override
  public synchronized Set<String> findRecurringAnnotationKeys() {
    Set<String> keys = new HashSet<>();
    for (RecurringJobDefinition definition : recurringJobs.values()) {
      if (isAnnotationMaster(definition) && definition.businessKey() != null) {
        keys.add(definition.businessKey());
      }
    }
    return keys;
  }

  private boolean isAnnotationMaster(RecurringJobDefinition definition) {
    return recurringTags
        .getOrDefault(definition.id(), Set.of())
        .contains(RecurringJobStore.ANNOTATION_TAG);
  }

  @Override
  public synchronized Optional<Instant> findEarliestRecurringNextFire(Set<String> annotationKeys) {
    Instant earliest = null;
    for (RecurringJobDefinition definition : recurringJobs.values()) {
      String key = definition.businessKey();
      if (isAnnotationMaster(definition) && (key == null || !annotationKeys.contains(key))) {
        continue;
      }
      if (definition.paused() || definition.nextFire() == null) {
        continue;
      }
      if (earliest == null || definition.nextFire().isBefore(earliest)) {
        earliest = definition.nextFire();
      }
    }
    return Optional.ofNullable(earliest);
  }

  @Override
  public synchronized int cancelOrphanedRecurringAnnotationJobs(
      Set<String> knownBusinessKeys, Instant nodeStartTime) {
    List<UUID> orphanIds = new ArrayList<>();
    for (RecurringJobDefinition definition : recurringJobs.values()) {
      String businessKey = definition.businessKey();
      if (recurringTags
              .getOrDefault(definition.id(), Set.of())
              .contains(RecurringJobStore.ANNOTATION_TAG)
          && businessKey != null
          && !knownBusinessKeys.contains(businessKey)
          && definition.createdAt().isBefore(nodeStartTime)) {
        orphanIds.add(definition.id());
      }
    }
    orphanIds.forEach(this::removeRecurring);
    return orphanIds.size();
  }

  @Override
  public synchronized UUID createRecurring(RecurringJobDefinition definition, List<String> tags) {
    putRecurring(definition);
    recurringTags.put(definition.id(), new HashSet<>(tags));
    return definition.id();
  }

  @Override
  public synchronized boolean updateRecurring(
      UUID id, RecurringJobDefinition definition, List<String> tags) {
    return updateRecurring(id, definition, tags, false);
  }

  @Override
  public synchronized boolean updateRecurringPreservingExecutionTarget(
      UUID id, RecurringJobDefinition definition, List<String> tags) {
    return updateRecurring(id, definition, tags, true);
  }

  private boolean updateRecurring(
      UUID id, RecurringJobDefinition definition, List<String> tags, boolean preserveTarget) {
    RecurringJobDefinition existing = recurringJobs.get(id);
    if (existing == null) {
      return false;
    }
    if (!id.equals(definition.id())) {
      throw new IllegalArgumentException("recurring definition id must match update id");
    }
    boolean sameSchedule =
        existing.cronExpr().equals(definition.cronExpr())
            && existing.zoneId().equals(definition.zoneId());
    putRecurring(
        new RecurringJobDefinition(
            id,
            definition.cronExpr(),
            definition.zoneId(),
            sameSchedule ? existing.nextFire() : definition.nextFire(),
            definition.paused(),
            definition.pausedAt(),
            definition.priority(),
            definition.maxRetries(),
            definition.backoffPolicy(),
            definition.backoffParamMs(),
            definition.timeoutSec(),
            definition.payload(),
            definition.onSuccessPayload(),
            definition.onFailurePayload(),
            definition.businessKey(),
            definition.resourceName(),
            preserveTarget ? existing.executionTarget() : definition.executionTarget(),
            definition.createdAt(),
            definition.callerPrincipal(),
            definition.encryptedPayload(),
            definition.misfirePolicy(),
            definition.overlapPolicy()));
    recurringTags.put(id, new HashSet<>(tags));
    return true;
  }

  @Override
  public synchronized Optional<RecurringJobDefinition> replaceRecurringTags(
      RecurringJobDefinition expected, List<String> tags) {
    UUID id = expected.id();
    RecurringJobDefinition existing = recurringJobs.get(id);
    if (existing != null && existing.sameTemplate(expected)) {
      recurringTags.put(id, new HashSet<>(tags));
    }
    return Optional.ofNullable(existing);
  }

  @Override
  public synchronized Optional<RecurringJobDefinition> getRecurring(UUID id) {
    return Optional.ofNullable(recurringJobs.get(id));
  }

  @Override
  public synchronized Optional<RecurringJobDefinition> findRecurringByBusinessKey(
      String businessKey) {
    if (businessKey == null) {
      return Optional.empty();
    }
    UUID id = recurringBusinessKeys.get(businessKey);
    return id == null ? Optional.empty() : Optional.ofNullable(recurringJobs.get(id));
  }

  @Override
  public Set<UUID> commitRecurringExecutions(List<RecurringExecutionPlan> plans) {
    throw unsupported("commitRecurringExecutions");
  }

  @Override
  public void advanceNextFire(UUID id, Instant nextFire) {
    throw unsupported("advanceNextFire");
  }

  @Override
  public boolean pauseRecurring(UUID id) {
    throw unsupported("pauseRecurring");
  }

  @Override
  public boolean resumeRecurring(UUID id) {
    throw unsupported("resumeRecurring");
  }

  @Override
  public boolean cancelRecurringAndArchive(UUID id, ArchiveReason reason) {
    throw unsupported("cancelRecurringAndArchive");
  }

  @Override
  public Optional<ArchivedRecurringJob> findArchivedRecurring(UUID id) {
    throw unsupported("findArchivedRecurring");
  }

  @Override
  public int cancelRecurringJobsByTag(String tag) {
    throw unsupported("cancelRecurringJobsByTag");
  }

  @Override
  public boolean cancelRecurringJobByBusinessKey(String businessKey) {
    throw unsupported("cancelRecurringJobByBusinessKey");
  }

  @Override
  public int cancelRecurringJobsByBusinessKeys(Set<String> businessKeys) {
    throw unsupported("cancelRecurringJobsByBusinessKeys");
  }

  @Override
  public List<RecurringJobDefinition> listAll() {
    throw unsupported("listAll");
  }

  @Override
  public List<RecurringJobDefinition> searchRecurring(JobFilter filter, int limit, int offset) {
    throw unsupported("searchRecurring");
  }

  @Override
  public List<StoredRecurringJob> searchStoredRecurring(JobFilter filter, int limit, int offset) {
    throw unsupported("searchStoredRecurring");
  }

  @Override
  public long countRecurring(JobFilter filter) {
    throw unsupported("countRecurring");
  }

  private static UnsupportedOperationException unsupported(String method) {
    return new UnsupportedOperationException(method + " is outside the clocked Quarkus fixture");
  }

  private void putRecurring(RecurringJobDefinition definition) {
    RecurringJobDefinition previous = recurringJobs.put(definition.id(), definition);
    if (previous != null && previous.businessKey() != null) {
      recurringBusinessKeys.remove(previous.businessKey());
    }
    if (definition.businessKey() != null) {
      recurringBusinessKeys.put(definition.businessKey(), definition.id());
    }
  }

  private void removeRecurring(UUID id) {
    RecurringJobDefinition removed = recurringJobs.remove(id);
    recurringTags.remove(id);
    if (removed != null && removed.businessKey() != null) {
      recurringBusinessKeys.remove(removed.businessKey());
    }
  }
}
