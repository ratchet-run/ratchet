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
package run.ratchet.ri.core.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import run.ratchet.api.JobResult;
import run.ratchet.api.JobStatus;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.WorkflowCondition.ConditionType;
import run.ratchet.api.event.ChainCompletedEvent;
import run.ratchet.api.event.ChainFailedEvent;
import run.ratchet.ri.core.CompletionReads;
import run.ratchet.ri.core.WorkflowConditionEvaluator;
import run.ratchet.ri.testutil.JsonbTestPayloadSerializer;
import run.ratchet.spi.AfterCommitRegistrar;
import run.ratchet.spi.BeanResolver;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.JobMetadata;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.entity.WorkflowConditionEntity;
import run.ratchet.store.spi.BatchStore;
import run.ratchet.store.spi.JobBatchStatusStore;
import run.ratchet.store.spi.JobCrudStore;
import run.ratchet.store.spi.JobTerminalStore;
import run.ratchet.store.spi.TransactionalCompletionStore;
import run.ratchet.store.spi.WorkflowConditionStore;

/** A node finishes a job whose workflow predicate exists only in a newer application version. */
public class WorkflowMissingPredicateTest {
  private static final String MISSING = "example.AddedInTheNextVersion";
  private static final String HERE = WorkflowMissingPredicateTest.class.getName();

  private final JobCrudStore jobs = mock(JobCrudStore.class);
  private final WorkflowConditionStore conditions = mock(WorkflowConditionStore.class);
  private final JsonbTestPayloadSerializer serializer = new JsonbTestPayloadSerializer();
  private final JobEntity parent = job(JobStatus.SUCCEEDED, JobExecutionType.SINGLE);
  private final List<JobEntity> children = new ArrayList<>();
  private final WorkflowConditionEvaluator evaluator =
      new WorkflowConditionEvaluator(
          (BatchStore) null, mock(BeanResolver.class), name -> true, serializer);
  private final List<Runnable> afterCommit = new ArrayList<>();
  private final WorkflowScheduler scheduler =
      new WorkflowScheduler(
          jobs,
          mock(JobTerminalStore.class),
          mock(JobBatchStatusStore.class),
          RatchetOptions.defaults(),
          conditions,
          evaluator,
          Clock.systemUTC(),
          null,
          action -> {
            afterCommit.add(action);
            return AfterCommitRegistrar.Result.REGISTERED;
          });

  public static boolean approved(JobResult<?> result) {
    return result.isSuccess();
  }

  public static boolean broken(JobResult<?> result) {
    throw new NoClassDefFoundError("data of the application");
  }

  public static boolean missingType(JobResult<?> result) {
    throw new TypeNotPresentException("example.NewResult", null);
  }

  public static boolean throwsNormally(JobResult<?> result) {
    throw new IllegalStateException("predicate failed");
  }

  private static boolean refused(JobResult<?> result) {
    return true;
  }

  @AfterEach
  void cleanup() {
    WorkflowScheduler.forgetConditions();
  }

  @ParameterizedTest
  @CsvSource({
    "example.AddedInTheNextVersion, approved",
    "run.ratchet.ri.core.internal.WorkflowMissingPredicateTest, addedLater"
  })
  void missingCodeStopsBeforeSuccessFallback(String target, String method) {
    var first = branch(0, ConditionType.CUSTOM, target, method);
    var fallback = branch(1, ConditionType.SUCCESS, null, null);
    when(conditions.findConditionsByParentJobId(parent.getId()))
        .thenReturn(List.of(first, fallback));
    var missing = scheduler.findMissingConditionTarget(parent.getId()).orElseThrow();
    when(jobs.findMetadataByIds(any())).thenReturn(metadata(children));
    var plan = scheduler.planCompletion(parent, false);
    verify(conditions).findConditionsByParentJobId(parent.getId());
    assertEquals(missing.failure().getMessage(), plan.undecided().missingCode());
    assertTrue(plan.undecided().missingCode().contains(target));
    String error =
        "Cannot decide which workflow branch of job "
            + parent.getId()
            + " runs: the condition of branch "
            + first.getChildJobId()
            + " cannot be loaded: "
            + plan.undecided().missingCode();
    assertEquals(error, plan.undecided().error());
    assertEquals(2, plan.dependencies().size());
    for (var change : plan.dependencies()) {
      assertEquals(JobStatus.CANCELED, change.status());
      assertEquals(error, change.errorMessage());
    }
    assertEquals(List.of(error), failures(plan));
  }

  private List<String> failures(WorkflowCompletionPlan plan) {
    return plan.events().stream()
        .filter(ChainFailedEvent.class::isInstance)
        .map(ChainFailedEvent.class::cast)
        .map(ChainFailedEvent::getErrorMessage)
        .toList();
  }

  @Test
  void failedParentReportsBothErrorsOnce() {
    parent.setStatus(JobStatus.FAILED);
    parent.setLastError("body failed");
    var plan =
        plan(
            branch(0, ConditionType.SUCCESS, null, null),
            branch(1, ConditionType.CUSTOM, MISSING, "approved"),
            branch(2, ConditionType.FAILURE, null, null));
    String error = plan.undecided().error();
    assertEquals(List.of("body failed; " + error), failures(plan));
    assertNull(plan.dependencies().get(0).errorMessage());
    assertEquals(error, plan.dependencies().get(1).errorMessage());
    assertEquals(error, plan.dependencies().get(2).errorMessage());
  }

  @Test
  void earlierMatchWins() {
    var first = branch(0, ConditionType.CUSTOM, HERE, "approved");
    var plan = plan(first, branch(1, ConditionType.CUSTOM, MISSING, "approved"));
    assertNull(plan.undecided());
    assertEquals(first.getChildJobId(), plan.dependencies().get(0).jobId());
    assertEquals(JobStatus.PENDING, plan.dependencies().get(0).status());
    assertEquals(JobStatus.CANCELED, plan.dependencies().get(1).status());
    assertTrue(failures(plan).isEmpty());
  }

  @Test
  void lastStepReportsEitherFailureOrCompletion() {
    parent.setJobType(JobExecutionType.CHAIN_STEP);
    var undecided = plan(branch(0, ConditionType.CUSTOM, MISSING, "approved"));
    assertEquals(List.of(undecided.undecided().error()), failures(undecided));
    assertEquals(0, completions(undecided));
    var decided = plan(branch(0, ConditionType.CUSTOM, HERE, "approved"));
    assertTrue(failures(decided).isEmpty());
    assertEquals(1, completions(decided));
  }

  private static long completions(WorkflowCompletionPlan plan) {
    return plan.events().stream().filter(ChainCompletedEvent.class::isInstance).count();
  }

  /** The method is found, but its signature names a result class that this node does not have. */
  public static final class GenericPredicate {
    public static boolean approved(JobResult<AddedLater> result) {
      return false;
    }
  }

  public static final class AddedLater {}

  @Test
  void missingResultTypeInThePredicateSignatureStopsTheRoute() {
    Thread thread = Thread.currentThread();
    ClassLoader application = thread.getContextClassLoader();
    var first = branch(0, ConditionType.CUSTOM, GenericPredicate.class.getName(), "approved");
    var fallback = branch(1, ConditionType.SUCCESS, null, null);
    thread.setContextClassLoader(
        new ClassLoader(application) {
          @Override
          protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            if (name.equals(AddedLater.class.getName())) throw new ClassNotFoundException(name);
            if (!name.equals(GenericPredicate.class.getName())) {
              return super.loadClass(name, resolve);
            }
            Class<?> loaded = findLoadedClass(name);
            if (loaded != null) return loaded;
            try (var in = getResourceAsStream(name.replace('.', '/') + ".class")) {
              byte[] bytes = in.readAllBytes();
              return defineClass(name, bytes, 0, bytes.length);
            } catch (IOException failure) {
              throw new ClassNotFoundException(name, failure);
            }
          }
        });
    try {
      var plan = plan(first, fallback);
      assertNull(plan.undecided().missingCode());
      assertTrue(plan.undecided().error().endsWith(TypeNotPresentException.class.getName()));
      assertTrue(
          plan.dependencies().stream().allMatch(change -> change.status() == JobStatus.CANCELED));
    } finally {
      thread.setContextClassLoader(application);
    }
  }

  @ParameterizedTest
  @CsvSource({
    "broken, java.lang.NoClassDefFoundError",
    "missingType, java.lang.TypeNotPresentException"
  })
  void brokenPredicateStillReleasesLinearChildAndLogsOnlyAfterCommit(String method, String type) {
    JobEntity linear = job(JobStatus.PENDING, JobExecutionType.CHAIN_STEP);
    linear.setScheduledTime(ChainScheduler.CHAIN_LOCK_TIME);
    when(jobs.findDependantMetadata(eq(parent.getId()), anyInt(), eq(0)))
        .thenReturn(List.of(JobMetadata.copyOf(linear)));
    List<String> errors = new ArrayList<>();
    Handler handler =
        new Handler() {
          @Override
          public void publish(LogRecord record) {
            if (record.getLevel().intValue() >= Level.SEVERE.intValue())
              errors.add(record.getMessage());
          }

          @Override
          public void flush() {}

          @Override
          public void close() {}
        };
    Logger logger = Logger.getLogger("run.ratchet.ri.core");
    logger.addHandler(handler);
    try {
      var plan = plan(branch(0, ConditionType.CUSTOM, HERE, method));
      assertNull(plan.undecided().missingCode());
      // The message of the error can hold application data, so only its type is stored.
      assertTrue(plan.undecided().error().endsWith(" cannot be loaded: " + type));
      assertEquals(JobStatus.CANCELED, plan.dependencies().get(0).status());
      var released = plan.dependencies().get(1);
      assertEquals(linear.getId(), released.jobId());
      assertTrue(released.scheduledTime().isBefore(ChainScheduler.CHAIN_LOCK_TIME));
      assertTrue(errors.isEmpty());
      assertTrue(afterCommit.isEmpty());
      scheduler.publishCompletion(plan);
      assertTrue(errors.isEmpty());
      afterCommit.forEach(Runnable::run);
      assertEquals(List.of(plan.undecided().error()), errors);
    } finally {
      logger.removeHandler(handler);
    }
  }

  @ParameterizedTest
  @CsvSource({"refused", "throwsNormally"})
  void ordinaryFailureAllowsFallback(String method) {
    var first = branch(0, ConditionType.CUSTOM, HERE, method);
    assertTrue(evaluator.findMissingTarget(first, parent.getId()).isEmpty());
    var fallback = branch(1, ConditionType.SUCCESS, null, null);
    var plan = plan(first, fallback);
    assertNull(plan.undecided());
    assertEquals(fallback.getChildJobId(), plan.dependencies().get(0).jobId());
    assertEquals(JobStatus.PENDING, plan.dependencies().get(0).status());
  }

  @ParameterizedTest
  @EnumSource(ConditionType.class)
  void checksOnlyPredicates(ConditionType type) {
    var condition = branch(0, type, MISSING, "approved");
    boolean predicate =
        type == ConditionType.CUSTOM
            || type == ConditionType.RESULT_VALUE
            || type == ConditionType.BATCH_CUSTOM;
    assertEquals(predicate, evaluator.findMissingTarget(condition, parent.getId()).isPresent());
    condition.setConditionExpression(null);
    assertTrue(evaluator.findMissingTarget(condition, parent.getId()).isEmpty());
  }

  @Test
  void bothReadViewsReuseOnlyTheCheckedParentUntilForgotten() {
    UUID id = parent.getId();
    var transactional = mock(TransactionalCompletionStore.class);
    var reads = CompletionReads.transactional(transactional);
    assertTrue(scheduler.findMissingConditionTarget(id).isEmpty());
    scheduler.planCompletion(parent, false);
    scheduler.planCompletion(parent, false, null, reads);
    verify(conditions).findConditionsByParentJobId(id);
    verify(transactional, never()).findConditionsForCompletion(id);
    var other = job(JobStatus.SUCCEEDED, JobExecutionType.SINGLE);
    scheduler.planCompletion(other, false);
    verify(conditions).findConditionsByParentJobId(other.getId());
    WorkflowScheduler.forgetConditions();
    scheduler.planCompletion(parent, false, null, reads);
    verify(transactional).findConditionsForCompletion(id);
  }

  @Test
  void unreadableRowsAreRetriedAtCompletion() {
    UUID id = parent.getId();
    when(conditions.findConditionsByParentJobId(id))
        .thenThrow(new IllegalArgumentException("bad row"));
    assertTrue(scheduler.findMissingConditionTarget(id).isEmpty());
    assertThrows(IllegalArgumentException.class, () -> scheduler.planCompletion(parent, false));
    verify(conditions, times(2)).findConditionsByParentJobId(id);
  }

  private WorkflowCompletionPlan plan(WorkflowConditionEntity... branches) {
    when(conditions.findConditionsByParentJobId(parent.getId())).thenReturn(List.of(branches));
    when(jobs.findMetadataByIds(any())).thenReturn(metadata(children));
    return scheduler.planCompletion(parent, false);
  }

  private static List<JobMetadata> metadata(List<JobEntity> jobs) {
    return jobs.stream().map(JobMetadata::copyOf).toList();
  }

  private WorkflowConditionEntity branch(
      int priority, ConditionType type, String target, String method) {
    JobEntity child = job(JobStatus.PENDING, JobExecutionType.WORKFLOW_BRANCH);
    children.add(child);
    var condition = new WorkflowConditionEntity();
    condition.setId(UUID.randomUUID());
    condition.setParentJobId(parent.getId());
    condition.setChildJobId(child.getId());
    condition.setConditionType(type);
    condition.setConditionPriority(priority);
    if (target != null) {
      condition.setConditionExpression(
          serializer.serialize(
              new JobPayload(
                  target, method, "(Lrun/ratchet/api/JobResult;)Z", true, List.of(), null)));
    }
    return condition;
  }

  private static JobEntity job(JobStatus status, JobExecutionType type) {
    var job = new JobEntity();
    job.setId(UUID.randomUUID());
    job.setStatus(status);
    job.setJobType(type);
    job.setScheduledTime(Instant.now());
    return job;
  }
}
