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

import com.cronutils.model.Cron;
import com.cronutils.model.time.ExecutionTime;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.jboss.logging.Logger;
import run.ratchet.api.JobStatus;
import run.ratchet.api.KeyRule;
import run.ratchet.api.NodeTagFilter;
import run.ratchet.api.RecurringMisfirePolicy;
import run.ratchet.api.RecurringOverlapPolicy;
import run.ratchet.ri.core.internal.ExecutionObserver;
import run.ratchet.ri.core.internal.JobTask;
import run.ratchet.ri.core.internal.RecurringFireTime;
import run.ratchet.ri.core.internal.RecurringRegistrationState;
import run.ratchet.spi.NodeTagAffinityProvider;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.spi.JobBulkStore;
import run.ratchet.store.spi.RecurringClaim;
import run.ratchet.store.spi.RecurringExecutionPlan;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.store.spi.RecurringScanPosition;

/** Claims due recurring masters, spawns child jobs, and advances next-fire times. */
@ApplicationScoped
@Transactional
public class RecurringJobExecutor {

  private static final Logger log = Logger.getLogger(RecurringJobExecutor.class);

  private final JobBulkStore jobBulkStore;
  private final RecurringJobStore recurringJobStore;
  private final RecurringRegistrationState registrationState;
  private final NodeTagAffinityProvider tagAffinityProvider;
  private final ExecutionObserver observer;
  private final Clock clock;
  private final RecurringScheduleLog scheduleLog = new RecurringScheduleLog(log);

  // Otherwise a run of bad schedules longer than one scan would starve every schedule behind it.
  private volatile RecurringScanPosition resumeAfter;

  protected RecurringJobExecutor() {
    this.jobBulkStore = null;
    this.recurringJobStore = null;
    this.registrationState = null;
    this.tagAffinityProvider = null;
    this.observer = null;
    this.clock = null;
  }

  public RecurringJobExecutor(
      JobBulkStore jobBulkStore,
      RecurringJobStore recurringJobStore,
      RecurringRegistrationState registrationState,
      NodeTagAffinityProvider tagAffinityProvider,
      ExecutionObserver observer) {
    this(
        jobBulkStore,
        recurringJobStore,
        registrationState,
        tagAffinityProvider,
        observer,
        Clock.systemUTC());
  }

  @Inject
  public RecurringJobExecutor(
      JobBulkStore jobBulkStore,
      Instance<RecurringJobStore> recurringJobStore,
      RecurringRegistrationState registrationState,
      NodeTagAffinityProvider tagAffinityProvider,
      ExecutionObserver observer,
      Clock clock) {
    this(
        jobBulkStore,
        recurringJobStore.isResolvable() ? recurringJobStore.get() : null,
        registrationState,
        tagAffinityProvider,
        observer,
        clock);
  }

  public RecurringJobExecutor(
      JobBulkStore jobBulkStore,
      RecurringJobStore recurringJobStore,
      RecurringRegistrationState registrationState,
      NodeTagAffinityProvider tagAffinityProvider,
      ExecutionObserver observer,
      Clock clock) {
    this.jobBulkStore = jobBulkStore;
    this.recurringJobStore = recurringJobStore;
    this.registrationState = registrationState;
    this.tagAffinityProvider = tagAffinityProvider;
    this.observer = Objects.requireNonNull(observer, "observer");
    this.clock = clock;
  }

  void enqueueChild(RecurringJobDefinition master, Instant fireTs) {
    JobEntity child = createChildFromMaster(master, fireTs);
    jobBulkStore.bulkInsert(List.of(child));
  }

  /**
   * Claims due recurring masters, creates child jobs, advances each master's next-fire timestamp,
   * and returns the number of masters processed.
   *
   * <p>Runs with the class-level Jakarta Transactions {@code REQUIRED} behavior.
   */
  public int process(int batchLimit, String nodeId) {
    RecurringScanPosition position = resumeAfter;
    resumeAfter = null;
    NodeTagFilter tagFilter =
        tagAffinityProvider != null ? tagAffinityProvider.tagFilter() : NodeTagFilter.NONE;
    Instant now = effective().instant();
    var planned = new HashMap<UUID, Occurrences>();
    var scan =
        recurringJobStore.claimRecurringExecutions(
            batchLimit,
            nodeId,
            tagFilter,
            position,
            master -> {
              // Startup grace gate: during the first ratchet.recurring.startup-grace-seconds after
              // this node finished its @Recurring registration pass, refuse to fire any master
              // whose business key is not in the local known-keys set. This closes the rolling-
              // deploy race where Node B's newer JAR removes an annotation but Node A (or even
              // Node B itself, before cleanup runs) might claim and fire the orphaned master
              // between scan cycles.
              if (registrationState != null
                  && !registrationState.shouldFire(master.businessKey())) {
                log.debugf(
                    "Recurring master %s (businessKey=%s) skipped — within startup grace and key"
                        + " not in local known set",
                    master.id(), master.businessKey());
                return false;
              }
              Occurrences result;
              try {
                result = occurrences(master, now);
              } catch (RuntimeException failure) {
                scheduleLog.unusable(master, failure);
                return false;
              }
              planned.put(master.id(), result);
              return true;
            });
    try {
      if (scan.resumeAfter() != null) {
        log.debugf("Recurring scan will resume after %s", scan.resumeAfter());
      }
      for (var schedule : scan.unreadable()) {
        scheduleLog.unreadable(schedule);
        var skew = JobTask.findUpgradePending(schedule.cause());
        if (skew != null) {
          observer.recordEnvelopeVersionSkew(
              schedule.id(), skew.version(), skew.maxSupportedVersion());
        }
      }
      List<RecurringExecutionPlan> plans = new ArrayList<>();
      for (RecurringClaim claim : scan.claims()) {
        var master = claim.definition();
        var result = planned.get(master.id());
        plans.add(new RecurringExecutionPlan(claim, result.children(), result.nextFire()));
      }
      if (!plans.isEmpty()) {
        var skipped = recurringJobStore.commitRecurringExecutions(plans);
        for (UUID id : skipped) {
          log.debugf("Recurring job %s skipped a run because an earlier run is active", id);
          observer.recordRecurringRunSkipped(id);
        }
        for (var plan : plans) {
          var master = plan.claim().definition();
          if (planned.get(master.id()).hasBacklog()) {
            log.infof(
                "Recurring job %s applied misfire policy %s; scheduled=%s",
                master.id(),
                master.misfirePolicy().action(),
                skipped.contains(master.id()) ? 0 : plan.children().size());
          }
        }
      }
      resumeAfter = scan.resumeAfter();
      return plans.size();
    } catch (RuntimeException | Error failure) {
      // Lease-backed stores would otherwise leave these schedules waiting for lease expiry.
      for (RecurringClaim claim : scan.claims()) {
        try {
          recurringJobStore.releaseClaim(claim);
        } catch (RuntimeException | Error releaseFailure) {
          if (failure != releaseFailure) {
            failure.addSuppressed(releaseFailure);
          }
        }
      }
      throw failure;
    }
  }

  private record Occurrences(List<JobEntity> children, Instant nextFire, boolean hasBacklog) {}

  private Occurrences occurrences(RecurringJobDefinition master, Instant now) {
    List<JobEntity> children = new ArrayList<>();
    Cron cron = RecurringScheduler.PARSER.parse(master.cronExpr());
    ZoneId zone = ZoneId.of(master.zoneId());
    ExecutionTime execTime = ExecutionTime.forCron(cron);

    Instant baseTime = master.nextFire() != null ? master.nextFire() : now;
    Optional<Instant> nextOpt = RecurringFireTime.nextExecution(execTime, baseTime, zone);
    boolean hasBacklog = nextOpt.isPresent() && nextOpt.get().isBefore(now);
    RecurringMisfirePolicy policy = master.misfirePolicy();

    if (!hasBacklog || policy.action() != RecurringMisfirePolicy.Action.SKIP) {
      children.add(createChildFromMaster(master, baseTime));
    }

    if (hasBacklog && policy.action() == RecurringMisfirePolicy.Action.CATCH_UP) {
      int limit =
          master.overlapPolicy() == RecurringOverlapPolicy.SKIP ? 1 : policy.maxCatchUpExecutions();
      while (nextOpt.isPresent() && nextOpt.get().isBefore(now) && children.size() < limit) {
        children.add(createChildFromMaster(master, nextOpt.get()));
        nextOpt = RecurringFireTime.nextExecution(execTime, nextOpt.get(), zone);
      }
    }

    if (nextOpt.isPresent() && nextOpt.get().isBefore(now)) {
      nextOpt = RecurringFireTime.nextExecution(execTime, now, zone);
    }

    return new Occurrences(children, nextOpt.orElse(null), hasBacklog);
  }

  private JobEntity createChildFromMaster(RecurringJobDefinition master, Instant fireTs) {
    JobEntity child = new JobEntity();
    child.setPayload(master.payload());
    child.setJobType(JobExecutionType.SINGLE);
    child.setStatus(JobStatus.PENDING);
    child.setScheduledTime(fireTs);
    child.setPriority(JobPriorityMapper.fromPersistedCode(master.priority()));
    child.setMaxRetries(master.maxRetries());
    child.setBackoffPolicy(master.backoffPolicy());
    child.setBackoffParamMs(master.backoffParamMs());
    child.setTimeoutSec(master.timeoutSec());
    child.setRecurringMasterId(master.id());
    child.setOnSuccessPayload(master.onSuccessPayload());
    child.setOnFailurePayload(master.onFailurePayload());
    child.setResourceName(master.resourceName());
    child.setExecutionTarget(
        KeyRule.EXECUTION_TARGET.normalizeOptionalForLookup(master.executionTarget()));
    child.setCallerPrincipal(master.callerPrincipal());
    child.setEncryptedPayload(master.encryptedPayload());
    child.setIdempotencyKey(UUID.randomUUID().toString());
    return child;
  }

  private Clock effective() {
    return clock != null ? clock : Clock.systemUTC();
  }
}
