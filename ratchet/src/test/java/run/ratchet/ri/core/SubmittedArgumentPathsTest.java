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

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.Serializable;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import run.ratchet.api.BatchContext;
import run.ratchet.api.JobBuilder;
import run.ratchet.api.JobContext;
import run.ratchet.api.JobPriority;
import run.ratchet.api.JobResult;
import run.ratchet.ri.core.internal.ChainScheduler;
import run.ratchet.ri.core.internal.JakartaAfterCommitRegistrar;
import run.ratchet.ri.core.internal.JobWakeupService;
import run.ratchet.ri.payload.DefaultJobInvocationResolver;
import run.ratchet.ri.security.JobPayloadInputValidator;
import run.ratchet.ri.testutil.JsonbTestPayloadSerializer;
import run.ratchet.spi.ClassPolicy;
import run.ratchet.spi.JobInvocation;
import run.ratchet.store.converter.PayloadSerializerHolder;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.spi.BatchStore;
import run.ratchet.store.spi.JobBulkStore;
import run.ratchet.store.spi.JobCrudStore;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.store.spi.TagStore;
import run.ratchet.store.spi.WorkflowConditionStore;

/**
 * Every submission path checks the arguments that a worker will restore from the stored payload.
 */
class SubmittedArgumentPathsTest {
  private final JobCrudStore jobStore = mock(JobCrudStore.class);
  private final JobBulkStore bulkStore = mock(JobBulkStore.class);
  private final BatchStore batchStore = mock(BatchStore.class);
  private final RecurringJobStore recurringStore = mock(RecurringJobStore.class);
  private final List<UUID> canceled = new ArrayList<>();
  private ClassPolicy policy = name -> true;
  private boolean argumentResolver;

  public interface Shape extends Serializable {}

  public record Circle(double radius) implements Shape {}

  public static class Pen {
    public void draw() {}

    public void draw(JobContext context) {}

    public void draw(BatchContext context) {}

    public void draw(String item) {}

    public boolean likes(JobResult<?> result) {
      return true;
    }
  }

  public static void draw(Shape shape) {}

  public static void drawAll(List<Shape> shapes) {}

  public static void onSuccess(JobContext context, Shape shape) {}

  public static void onFailure(JobContext context, Throwable failure, Shape shape) {}

  public static void onProgress(BatchContext context, Shape shape) {}

  public static boolean matches(JobResult<?> result, Shape shape) {
    return true;
  }

  public static boolean matches(BatchContext context, Shape shape) {
    return true;
  }

  public static void count(List<Circle> circles) {}

  public static void noop() {}

  public static void text(String item) {}

  @BeforeEach
  void setup() {
    PayloadSerializerHolder.set(new JsonbTestPayloadSerializer());
    when(jobStore.create(any(JobEntity.class)))
        .thenAnswer(
            call -> {
              JobEntity job = call.getArgument(0);
              if (job.getId() == null) job.setId(UUID.randomUUID());
              return job;
            });
    when(jobStore.findByIdLatest(any()))
        .thenAnswer(
            call -> {
              JobEntity parent = new JobEntity();
              parent.setId(call.getArgument(0));
              parent.setScheduledTime(ChainScheduler.CHAIN_LOCK_TIME);
              return Optional.of(parent);
            });
    when(batchStore.updateBatchTotalItems(any(), anyInt())).thenReturn(true);
    when(recurringStore.createRecurring(any(), any()))
        .thenAnswer(call -> call.<RecurringJobDefinition>getArgument(0).id());
  }

  @AfterEach
  void cleanup() {
    PayloadSerializerHolder.set(null);
  }

  @Test
  void mainInvocationsAreChecked() {
    assertAllRefused(mainInvocations());

    verify(jobStore, never()).create(any());
    verify(bulkStore, never()).bulkInsert(any());
    verify(recurringStore, never()).createRecurring(any(), any());
  }

  @Test
  void mainInvocationsAreNotCheckedWhenAResolverCanRepairThem() {
    argumentResolver = true;
    mainInvocations().forEach((name, submit) -> assertDoesNotThrow(submit, name));
  }

  @Test
  void callbacksConditionsAndHooksAreAlwaysChecked() {
    argumentResolver = true;
    assertAllRefused(otherInvocations());

    verify(jobStore, never()).create(any());
    verify(bulkStore, never()).bulkInsert(any());
  }

  @Test
  void hookThatIgnoresItsContextIsNotCheckedBecauseItsArgumentsAreNeverRestored() {
    policy = name -> !name.equals(Circle.class.getName());
    List<Circle> circles = List.of(new Circle(2));
    assertDoesNotThrow(
        () ->
            scheduler()
                .enqueueBatch("b")
                .forEach(List.of("a"), SubmittedArgumentPathsTest::text)
                .onProgress(context -> count(circles))
                .submit());
  }

  @Test
  void aRefusedLaterStreamItemCancelsTheBatchLikeAnyFailedSubmission() {
    ArrayList<Shape> empty = new ArrayList<>();
    ArrayList<Shape> circles = new ArrayList<>(List.of(new Circle(2)));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            scheduler()
                .<ArrayList<Shape>>streamingBatch("s")
                .fromStream(Stream.of(empty, circles))
                .process(SubmittedArgumentPathsTest::drawAll)
                .start());
    verify(bulkStore, never()).bulkInsert(any());
    assertEquals(1, canceled.size());
  }

  @Test
  void anObjectBuiltInTheLambdaIsRefusedOnEveryPath() {
    Map<String, Executable> submissions = new LinkedHashMap<>();
    submissions.put("job", () -> scheduler().enqueue(() -> new Pen().draw()).submit());
    submissions.put("onSuccess", () -> job().onSuccess(c -> new Pen().draw(c)).submit());
    submissions.put(
        "condition",
        () -> job().when(r -> new Pen().likes(r), SubmittedArgumentPathsTest::noop).submit());
    submissions.put(
        "batch item",
        () -> scheduler().enqueueBatch("b").forEach(List.of("a"), i -> new Pen().draw(i)).submit());
    submissions.put(
        "hook",
        () ->
            scheduler()
                .enqueueBatch("b")
                .forEach(List.of("a"), SubmittedArgumentPathsTest::text)
                .onProgress(c -> new Pen().draw(c))
                .submit());
    assertAllRefused(submissions);
    verify(jobStore, never()).create(any());
  }

  private static void assertAllRefused(Map<String, Executable> submissions) {
    assertAll(
        submissions.entrySet().stream()
            .map(
                submission ->
                    () ->
                        assertThrows(
                            IllegalArgumentException.class,
                            submission.getValue(),
                            submission.getKey())));
  }

  private Map<String, Executable> mainInvocations() {
    Circle circle = new Circle(2);
    Map<String, Executable> submissions = new LinkedHashMap<>();
    submissions.put("job", () -> scheduler().enqueue(() -> draw(circle)).submit());
    submissions.put(
        "signal-waiting job",
        () ->
            scheduler().enqueue(() -> draw(circle)).awaitSignal("k", Duration.ofHours(1)).submit());
    submissions.put("chain step", () -> job().then(() -> draw(circle)).submit());
    submissions.put("branch", () -> job().thenOnFailure(() -> draw(circle)).submit());
    submissions.put(
        "recurring job",
        () -> scheduler().scheduleRecurringUtc("0 0 * * * ?", () -> draw(circle)).submit());
    submissions.put(
        "batch item",
        () ->
            scheduler()
                .enqueueBatch("b")
                .forEach(List.of(circle), SubmittedArgumentPathsTest::draw)
                .submit());
    submissions.put(
        "streamed item",
        () ->
            scheduler()
                .<Circle>streamingBatch("s")
                .fromStream(Stream.of(circle))
                .process(SubmittedArgumentPathsTest::draw)
                .start());
    submissions.put(
        "pre-resolved invocation",
        () ->
            new DefaultInvocationSubmissionService(service(), new DefaultJobInvocationResolver())
                .enqueueInvocation(
                    new JobInvocation(
                        SubmittedArgumentPathsTest.class.getName(),
                        "draw",
                        "(L" + Shape.class.getName().replace('.', '/') + ";)V",
                        true,
                        List.of(circle),
                        null))
                .submit());
    return submissions;
  }

  private Map<String, Executable> otherInvocations() {
    Circle circle = new Circle(2);
    Map<String, Executable> submissions = new LinkedHashMap<>();
    submissions.put("onSuccess", () -> job().onSuccess(c -> onSuccess(c, circle)).submit());
    submissions.put("onFailure", () -> job().onFailure((c, e) -> onFailure(c, e, circle)).submit());
    submissions.put(
        "condition",
        () -> job().when(r -> matches(r, circle), SubmittedArgumentPathsTest::noop).submit());
    submissions.put(
        "batch condition",
        () ->
            scheduler()
                .enqueueBatch("b")
                .forEach(List.of("a"), SubmittedArgumentPathsTest::text)
                .thenWhenBatch(c -> matches(c, circle), SubmittedArgumentPathsTest::noop)
                .submit());
    submissions.put(
        "hook",
        () ->
            scheduler()
                .enqueueBatch("b")
                .forEach(List.of("a"), SubmittedArgumentPathsTest::text)
                .onProgress(c -> onProgress(c, circle))
                .submit());
    submissions.put(
        "streaming hook",
        () ->
            scheduler()
                .<String>streamingBatch("s")
                .fromStream(Stream.of("a"))
                .process(SubmittedArgumentPathsTest::text)
                .onBatchProgress(c -> onProgress(c, circle))
                .start());
    return submissions;
  }

  private JobBuilder job() {
    return scheduler().enqueue(SubmittedArgumentPathsTest::noop);
  }

  private DefaultJobSchedulerService scheduler() {
    return new DefaultJobSchedulerService(
        null,
        null,
        null,
        null,
        null,
        jobStore,
        mock(BatchStore.class),
        null,
        null,
        null,
        null,
        null,
        null,
        new DefaultJobInvocationResolver(),
        service(),
        null,
        null,
        null,
        new JsonbTestPayloadSerializer(),
        null,
        Clock.systemUTC(),
        null,
        new JakartaAfterCommitRegistrar(),
        mock(BatchService.class),
        null,
        null);
  }

  private DefaultJobCreationService service() {
    DefaultJobCreationService service =
        new DefaultJobCreationService(
            mock(BatchService.class),
            jobStore,
            bulkStore,
            batchStore,
            mock(TagStore.class),
            mock(WorkflowConditionStore.class),
            recurringStore,
            new NoopWakeup(),
            mock(RecurringScheduler.class),
            new DefaultJobInvocationResolver(),
            new JobPayloadInputValidator(),
            null,
            null,
            null,
            policy,
            null,
            null,
            Clock.systemUTC(),
            true,
            null,
            null,
            new JakartaAfterCommitRegistrar(),
            null);
    service.configureArgumentResolver(() -> argumentResolver);
    service.configureCancellation(null, canceled::add);
    return service;
  }

  private static final class NoopWakeup extends JobWakeupService {
    @Override
    public void notify(JobPriority priority, boolean immediate, String target) {}

    @Override
    public void notifyIfNeeded(
        JobExecutionType type, JobPriority priority, Duration delay, String target) {}
  }
}
