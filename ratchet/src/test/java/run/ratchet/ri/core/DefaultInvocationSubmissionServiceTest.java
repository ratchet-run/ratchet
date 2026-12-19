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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.invocation.InvocationOnMock;
import org.mockito.junit.jupiter.MockitoExtension;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.JobBuilder;
import run.ratchet.api.JobOptions;
import run.ratchet.api.JobPriority;
import run.ratchet.api.ResourceLimit;
import run.ratchet.api.SerializableCheckedRunnable;
import run.ratchet.api.WorkflowCondition;
import run.ratchet.api.event.BatchChunkFailureEvent;
import run.ratchet.ri.core.internal.ChainScheduler;
import run.ratchet.ri.core.internal.InternalEventPublisher;
import run.ratchet.ri.core.internal.JakartaAfterCommitRegistrar;
import run.ratchet.ri.core.internal.JobWakeupService;
import run.ratchet.ri.payload.DefaultJobInvocationResolver;
import run.ratchet.ri.security.DefaultErrorSanitizer;
import run.ratchet.ri.security.JobPayloadInputValidator;
import run.ratchet.spi.ClassPolicy;
import run.ratchet.spi.JobInvocation;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionType;
import run.ratchet.store.entity.WorkflowConditionEntity;
import run.ratchet.store.spi.BatchStore;
import run.ratchet.store.spi.JobBulkStore;
import run.ratchet.store.spi.JobCrudStore;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.store.spi.ResourcePermitStore;
import run.ratchet.store.spi.TagStore;
import run.ratchet.store.spi.WorkflowConditionStore;

@ExtendWith(MockitoExtension.class)
class DefaultInvocationSubmissionServiceTest {
  @Test
  void taskRuntimeSlotsAreRejectedAtSubmit() {
    JobInvocation invocation =
        new JobInvocation(
            TARGET,
            "sendInvoice",
            "(Ljava/lang/String;)V",
            true,
            Arrays.asList((Object) null),
            List.of(0));
    var error =
        assertThrows(
            IllegalArgumentException.class, () -> service.enqueueInvocation(invocation).submit());
    Assertions.assertTrue(error.getMessage().contains("job task receives no runtime arguments"));
    verify(jobCrudStore, Mockito.never()).create(any());
  }

  @Test
  void batchInvocationRuntimeSlotsAreRejected() {
    DefaultBatchBuilder builder = new DefaultBatchBuilder("indexed", creationService);
    JobInvocation invocation =
        new JobInvocation(
            TARGET,
            "sendInvoice",
            "(Ljava/lang/String;)V",
            true,
            Arrays.asList((Object) null),
            List.of(0));
    assertThrows(
        IllegalArgumentException.class,
        () -> builder.forEachInvocation(List.of("item"), item -> invocation));
  }

  @Test
  void streamingInvocationBatchRuntimeSlotsAreRejected() {
    JobInvocation invocation =
        new JobInvocation(
            TARGET,
            "sendInvoice",
            "(Ljava/lang/String;)V",
            true,
            Arrays.asList((Object) null),
            List.of(0));
    var error =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                service
                    .invocationStreamingBatch("stream")
                    .fromStream(Stream.of("item"))
                    .process(item -> invocation)
                    .start());
    Assertions.assertTrue(error.getMessage().contains("job task receives no runtime arguments"));
    verify(jobBulkStore, Mockito.never()).bulkInsert(any());
  }

  private static final String TARGET = DefaultInvocationSubmissionServiceTest.class.getName();

  @Mock private JobCrudStore jobCrudStore;
  @Mock private JobBulkStore jobBulkStore;
  @Mock private BatchStore batchStore;
  @Mock private TagStore tagStore;
  @Mock private WorkflowConditionStore workflowConditionStore;
  @Mock private RecurringJobStore recurringJobStore;
  @Mock private RecurringScheduler recurringScheduler;
  @Mock private ResourcePermitStore resourcePermitStore;

  private DefaultJobCreationService creationService;
  private DefaultInvocationSubmissionService service;

  public static void sendInvoice(String invoiceId) {}

  public static class Report {
    public void archive() {}
  }

  public static Report report() {
    return new Report();
  }

  public static void use(Report report) {}

  public static void deliver(Report report, String orderId) {}

  public static int count() {
    return 1;
  }

  public static Integer boxed(Integer value) {
    return value;
  }

  public static void primitive(int value) {}

  public static List<Report> reports() {
    return List.of();
  }

  public abstract static class StringList implements List<String> {}

  public static List<String> stringValues() {
    return List.of();
  }

  public static ArrayList<String> arrayValues() {
    return new ArrayList<>();
  }

  public static StringList fixedValues() {
    return null;
  }

  public static void stringCollection(Collection<String> values) {}

  public static void longCollection(Collection<Long> values) {}

  public static void longs(List<Long> values) {}

  public static class Outer<T> {
    public class Item {}
  }

  public abstract static class OuterItems<T> extends ArrayList<Outer<T>.Item> {}

  public static OuterItems<String> outerItems() {
    return null;
  }

  public static void stringItems(List<Outer<String>.Item> values) {}

  public static void longItems(List<Outer<Long>.Item> values) {}

  public static class Holder<T> {
    public class Entry<U> {}

    public abstract class Entries extends ArrayList<Entry<String>> {}

    public abstract class Nested extends Entry<String> {}

    public class Bag extends ArrayList<T> {}

    public abstract class Cross extends Holder<String>.Bag {
      protected Cross(Holder<String> other) {
        other.super();
      }
    }
  }

  public static class Shell<T> {
    public class Other<Y> {}

    public class Base<X> extends Shell<String>.Other<X> {
      public Base(Shell<String> other) {
        other.super();
      }
    }

    public class Inner extends Base<T> {
      public Inner(Shell<String> other) {
        super(other);
      }
    }
  }

  public static class Loop<T> {
    public class Other<Y> {}

    public class Base<X> extends Loop<List<X>>.Other<X> {
      public Base(Loop<List<X>> other) {
        other.super();
      }
    }

    public class Inner extends Base<T> {
      public Inner(Loop<List<T>> other) {
        super(other);
      }
    }
  }

  public static class Graph<T> extends ArrayList<T> {
    public class Node extends Graph<T> {}
  }

  public static Graph<Integer>.Node graphNode() {
    return null;
  }

  @SuppressWarnings("rawtypes")
  public static Graph.Node rawGraphNode() {
    return null;
  }

  public static void integers(List<Integer> values) {}

  public static class Expanding<T> extends ArrayList<T> {
    public class Inner extends Expanding<List<T>> {}
  }

  public static class Indirect<T> extends ArrayList<T> {
    public class Mid<X> extends Indirect<X> {}

    public class Inner extends Mid<List<T>> {}
  }

  @SuppressWarnings("rawtypes")
  public static Expanding.Inner rawExpandingInner() {
    return null;
  }

  @SuppressWarnings("rawtypes")
  public static Indirect.Inner rawIndirectInner() {
    return null;
  }

  @SuppressWarnings("rawtypes")
  public static Shell.Inner rawShellInner() {
    return null;
  }

  @SuppressWarnings("rawtypes")
  public static Loop.Inner rawLoopInner() {
    return null;
  }

  public static void acceptIntegerShellOther(Shell<String>.Other<Integer> value) {}

  public static void acceptLoopOther(Loop<List<String>>.Other<String> value) {}

  public static Holder<Integer>.Cross crossBag() {
    return null;
  }

  public static Outer<String>.Item stringOuterItem() {
    return null;
  }

  public static void acceptStringOuterItem(Outer<String>.Item value) {}

  public static void acceptLongOuterItem(Outer<Long>.Item value) {}

  public static void acceptLongHolderEntry(Holder<Long>.Entry<String> value) {}

  public static Map.Entry<String, Long> mapEntry() {
    return null;
  }

  public static void acceptMapEntry(Map.Entry<String, Long> value) {}

  public static Holder<Integer>.Entries heldEntries() {
    return null;
  }

  public static Holder<Integer>.Nested nestedEntry() {
    return null;
  }

  public static void stringEntries(List<Holder<Integer>.Entry<String>> values) {}

  public static void longEntries(List<Holder<Integer>.Entry<Long>> values) {}

  public static void stringEntry(Holder<Integer>.Entry<String> value) {}

  public static void longEntry(Holder<Integer>.Entry<Long> value) {}

  public static void consume(List<Report> values) {}

  public static void strings(List<String> values) {}

  public static void anyList(List<?> values) {}

  public static void number(Number value) {}

  public static Object unknown() {
    return null;
  }

  public static <T> List<T> generic() {
    return List.of();
  }

  private JobBuilder builder(SerializableCheckedRunnable root) {
    return new DefaultJobBuilder(newCreationService(name -> true), root, Duration.ZERO);
  }

  @Test
  void checksEveryEdgeAndBranchesFromRoot() {
    String orderId = UUID.randomUUID().toString();
    builder(DefaultInvocationSubmissionServiceTest::report)
        .thenWithResult((Report report) -> deliver(report, orderId))
        .thenOnSuccessWithResult(DefaultInvocationSubmissionServiceTest::use)
        .submit();
    var jobs = ArgumentCaptor.forClass(JobEntity.class);
    verify(jobCrudStore, Mockito.times(3)).create(jobs.capture());
    var rows = jobs.getAllValues();
    assertEquals(Arrays.asList(0, null), rows.get(1).getPayload().runtimeArgIndexes());
    assertEquals(Arrays.asList(null, orderId), rows.get(1).getPayload().args());
    assertEquals(List.of(0), rows.get(2).getPayload().runtimeArgIndexes());
    assertEquals(rows.get(0).getId(), rows.get(2).getDependsOn());
  }

  @Test
  void acceptsBoxingConcreteListsAndUnknownResults() {
    builder(DefaultInvocationSubmissionServiceTest::count)
        .thenWithResult(DefaultInvocationSubmissionServiceTest::boxed)
        .thenWithResult(DefaultInvocationSubmissionServiceTest::primitive)
        .submit();
    builder(DefaultInvocationSubmissionServiceTest::reports)
        .thenWithResult(DefaultInvocationSubmissionServiceTest::consume)
        .submit();
    builder(DefaultInvocationSubmissionServiceTest::reports)
        .thenWithResult(DefaultInvocationSubmissionServiceTest::anyList)
        .submit();
    builder(DefaultInvocationSubmissionServiceTest::count)
        .thenWithResult(DefaultInvocationSubmissionServiceTest::number)
        .submit();
    builder(DefaultInvocationSubmissionServiceTest::unknown)
        .thenWithResult(DefaultInvocationSubmissionServiceTest::use)
        .submit();
    builder(DefaultInvocationSubmissionServiceTest::generic)
        .thenWithResult(DefaultInvocationSubmissionServiceTest::strings)
        .submit();
  }

  @Test
  void listToCollectionChecksElementType() {
    builder(DefaultInvocationSubmissionServiceTest::stringValues)
        .thenWithResult(DefaultInvocationSubmissionServiceTest::stringCollection)
        .submit();
    reject(
        builder(DefaultInvocationSubmissionServiceTest::stringValues)
            .thenWithResult(DefaultInvocationSubmissionServiceTest::longCollection),
        "stringValues",
        "longCollection");
  }

  @Test
  void arrayListToListChecksElementType() {
    builder(DefaultInvocationSubmissionServiceTest::arrayValues)
        .thenWithResult(DefaultInvocationSubmissionServiceTest::strings)
        .submit();
    reject(
        builder(DefaultInvocationSubmissionServiceTest::arrayValues)
            .thenWithResult(DefaultInvocationSubmissionServiceTest::longs),
        "arrayValues",
        "longs");
  }

  @Test
  void fixedListToCollectionChecksElementType() {
    builder(DefaultInvocationSubmissionServiceTest::fixedValues)
        .thenWithResult(DefaultInvocationSubmissionServiceTest::stringCollection)
        .submit();
    reject(
        builder(DefaultInvocationSubmissionServiceTest::fixedValues)
            .thenWithResult(DefaultInvocationSubmissionServiceTest::longCollection),
        "fixedValues",
        "longCollection");
  }

  @Test
  void inheritedOwnerTypeChecksItsArguments() {
    builder(DefaultInvocationSubmissionServiceTest::outerItems)
        .thenWithResult(DefaultInvocationSubmissionServiceTest::stringItems)
        .submit();
    reject(
        builder(DefaultInvocationSubmissionServiceTest::outerItems)
            .thenWithResult(DefaultInvocationSubmissionServiceTest::longItems),
        "outerItems",
        "longItems");
  }

  @Test
  void enclosingTypeArgumentsBindInheritedElementTypes() {
    builder(DefaultInvocationSubmissionServiceTest::heldEntries)
        .thenWithResult(DefaultInvocationSubmissionServiceTest::stringEntries)
        .submit();
    reject(
        builder(DefaultInvocationSubmissionServiceTest::heldEntries)
            .thenWithResult(DefaultInvocationSubmissionServiceTest::longEntries),
        "heldEntries",
        "longEntries");
  }

  @Test
  void innerSupertypeNamingItsEnclosingVariableStillChecks() {
    builder(DefaultInvocationSubmissionServiceTest::nestedEntry)
        .thenWithResult(DefaultInvocationSubmissionServiceTest::stringEntry)
        .submit();
    reject(
        builder(DefaultInvocationSubmissionServiceTest::nestedEntry)
            .thenWithResult(DefaultInvocationSubmissionServiceTest::longEntry),
        "nestedEntry",
        "longEntry");
  }

  @Test
  void directOwnerTypeIsCompared() {
    builder(DefaultInvocationSubmissionServiceTest::stringOuterItem)
        .thenWithResult(DefaultInvocationSubmissionServiceTest::acceptStringOuterItem)
        .submit();
    builder(DefaultInvocationSubmissionServiceTest::mapEntry)
        .thenWithResult(DefaultInvocationSubmissionServiceTest::acceptMapEntry)
        .submit();
    reject(
        builder(DefaultInvocationSubmissionServiceTest::stringOuterItem)
            .thenWithResult(DefaultInvocationSubmissionServiceTest::acceptLongOuterItem),
        "stringOuterItem",
        "acceptLongOuterItem");
    reject(
        builder(DefaultInvocationSubmissionServiceTest::nestedEntry)
            .thenWithResult(DefaultInvocationSubmissionServiceTest::acceptLongHolderEntry),
        "nestedEntry",
        "acceptLongHolderEntry");
  }

  @Test
  void supertypeOwnerFromAnotherInstanceIsNotBound() {
    builder(DefaultInvocationSubmissionServiceTest::rawShellInner)
        .thenWithResult(DefaultInvocationSubmissionServiceTest::acceptIntegerShellOther)
        .submit();
    builder(DefaultInvocationSubmissionServiceTest::rawLoopInner)
        .thenWithResult(DefaultInvocationSubmissionServiceTest::acceptLoopOther)
        .submit();
  }

  @Test
  void innerTypeExtendingItsEnclosingTypeKeepsItsArguments() {
    builder(DefaultInvocationSubmissionServiceTest::graphNode)
        .thenWithResult(DefaultInvocationSubmissionServiceTest::integers)
        .submit();
    builder(DefaultInvocationSubmissionServiceTest::rawGraphNode)
        .thenWithResult(DefaultInvocationSubmissionServiceTest::strings)
        .submit();
    reject(
        builder(DefaultInvocationSubmissionServiceTest::graphNode)
            .thenWithResult(DefaultInvocationSubmissionServiceTest::longs),
        "graphNode",
        "longs");
  }

  @Test
  void bindingThatLeadsBackToItsVariableIsNotRejected() {
    builder(DefaultInvocationSubmissionServiceTest::rawExpandingInner)
        .thenWithResult(DefaultInvocationSubmissionServiceTest::strings)
        .submit();
    builder(DefaultInvocationSubmissionServiceTest::rawIndirectInner)
        .thenWithResult(DefaultInvocationSubmissionServiceTest::strings)
        .submit();
  }

  @Test
  void enclosingVariableBoundTwiceIsNotRejected() {
    builder(DefaultInvocationSubmissionServiceTest::crossBag)
        .thenWithResult(DefaultInvocationSubmissionServiceTest::strings)
        .submit();
  }

  @Test
  void rejectsInvalidEdgesBeforeCreatingRoot() {
    reject(
        builder(DefaultInvocationSubmissionServiceTest::count)
            .thenWithResult(DefaultInvocationSubmissionServiceTest::use),
        "count",
        "use");
    reject(
        builder(DefaultInvocationSubmissionServiceTest::report)
            .then(DefaultInvocationSubmissionServiceTest::count)
            .thenWithResult(DefaultInvocationSubmissionServiceTest::use),
        "count",
        "use");
    reject(
        builder(DefaultInvocationSubmissionServiceTest::report)
            .thenWithResult(DefaultInvocationSubmissionServiceTest::use)
            .thenWithResult(DefaultInvocationSubmissionServiceTest::use),
        "use",
        "void");
    reject(
        builder(DefaultInvocationSubmissionServiceTest::reports)
            .thenOnSuccessWithResult(DefaultInvocationSubmissionServiceTest::consume)
            .thenOnSuccessWithResult(DefaultInvocationSubmissionServiceTest::strings),
        "reports",
        "strings");
    reject(
        builder(DefaultInvocationSubmissionServiceTest::invoice)
            .thenWithResult((String value) -> pair(value, value)),
        "invoice",
        "pair");
    reject(
        builder(DefaultInvocationSubmissionServiceTest::report).thenWithResult(Report::archive),
        "report",
        "archive");
    reject(
        builder(DefaultInvocationSubmissionServiceTest::report)
            .thenWithResult((Report ignored) -> count()),
        "report",
        "count");
    verify(jobCrudStore, Mockito.never()).create(any());
  }

  private void reject(JobBuilder builder, String previous, String next) {
    var error = assertThrows(IllegalArgumentException.class, builder::submit);
    assertTrue(error.getMessage().contains(previous), error::getMessage);
    assertTrue(error.getMessage().contains(next), error::getMessage);
  }

  @Test
  void checksArgumentPolicyIncludingGenericElements() {
    var restricted = newCreationService(name -> !name.equals(Report.class.getName()));
    var builder =
        new DefaultJobBuilder(
            restricted, DefaultInvocationSubmissionServiceTest::reports, Duration.ZERO);
    assertThrows(
        SecurityException.class,
        () -> builder.thenWithResult(DefaultInvocationSubmissionServiceTest::consume).submit());
    var direct =
        new DefaultJobBuilder(
            restricted, DefaultInvocationSubmissionServiceTest::report, Duration.ZERO);
    assertThrows(
        SecurityException.class,
        () -> direct.thenOnSuccessWithResult(DefaultInvocationSubmissionServiceTest::use).submit());
    verify(jobCrudStore, Mockito.never()).create(any());
  }

  public static String invoice() {
    return "invoice";
  }

  public static void pair(String first, String second) {}

  @Test
  void invocationSlotsOnlyAllowedOnChainAndSuccessBranch() {
    var root = new JobInvocation(TARGET, "invoice", "()Ljava/lang/String;", true, List.of(), null);
    var next =
        new JobInvocation(
            TARGET,
            "sendInvoice",
            "(Ljava/lang/String;)V",
            true,
            Arrays.asList((Object) null),
            List.of(0));
    assertThrows(
        IllegalArgumentException.class,
        () -> service.enqueueInvocation(root).thenOnFailure(next).submit());
    assertThrows(
        IllegalArgumentException.class,
        () -> service.enqueueInvocation(root).when(WorkflowCondition.success(), next).submit());
    var predicate =
        new JobInvocation(
            TARGET,
            "wasPaid",
            "(Ljava/lang/Object;)Z",
            true,
            Arrays.asList((Object) null),
            List.of(0));
    for (var slots : List.of(List.of(0, 0), List.of(0, 1), Arrays.asList(null, 1))) {
      var invalid =
          new JobInvocation(
              TARGET,
              "pair",
              "(Ljava/lang/String;Ljava/lang/String;)V",
              true,
              Arrays.asList(null, null),
              slots);
      var failure =
          assertThrows(
              IllegalArgumentException.class,
              () -> service.enqueueInvocation(root).then(invalid).submit());
      assertTrue(failure.getMessage().contains("invoice"));
      assertTrue(failure.getMessage().contains("pair"));
    }
    verify(jobCrudStore, Mockito.never()).create(any());
    var captured =
        new JobInvocation(
            TARGET,
            "pair",
            "(Ljava/lang/String;Ljava/lang/String;)V",
            true,
            Arrays.asList("order", null),
            Arrays.asList(null, 0));
    service.enqueueInvocation(root).then(captured).thenOnSuccess(next).submit();
    verify(jobCrudStore, Mockito.times(3)).create(any());

    service.enqueueInvocation(root).when(service.invocationCondition(predicate), root).submit();
    verify(jobCrudStore, Mockito.times(5)).create(any());
  }

  public static boolean wasPaid(Object result) {
    return true;
  }

  private static class NoopJobWakeupService extends JobWakeupService {
    @Override
    public void notify(JobPriority priority, boolean immediate, String executionTarget) {}

    @Override
    public void notifyIfNeeded(
        JobExecutionType jobType, JobPriority priority, Duration delay, String executionTarget) {}
  }

  @BeforeEach
  void setUp() {
    lenient().when(batchStore.updateBatchTotalItems(any(), anyInt())).thenReturn(true);
    lenient()
        .when(jobCrudStore.findByIdLatest(any()))
        .thenAnswer(
            invocation -> {
              JobEntity parent = new JobEntity();
              parent.setId(invocation.getArgument(0));
              parent.setScheduledTime(ChainScheduler.CHAIN_LOCK_TIME);
              return Optional.of(parent);
            });
    lenient()
        .when(resourcePermitStore.findResourceLimit("gateway"))
        .thenReturn(Optional.of(ResourceLimit.of("gateway", 1)));
    creationService = newCreationService(null);
    service =
        new DefaultInvocationSubmissionService(creationService, new DefaultJobInvocationResolver());
    lenient()
        .when(jobCrudStore.create(any(JobEntity.class)))
        .thenAnswer(DefaultInvocationSubmissionServiceTest::persist);
    lenient()
        .when(recurringJobStore.createRecurring(any(RecurringJobDefinition.class), any()))
        .thenAnswer(invocation -> invocation.<RecurringJobDefinition>getArgument(0).id());
  }

  private DefaultJobCreationService newCreationService(ClassPolicy classPolicy) {
    return newCreationService(classPolicy, null);
  }

  private DefaultJobCreationService newCreationService(
      ClassPolicy classPolicy, InternalEventPublisher eventPublisher) {
    return new DefaultJobCreationService(
        mock(BatchService.class),
        jobCrudStore,
        jobBulkStore,
        batchStore,
        tagStore,
        workflowConditionStore,
        recurringJobStore,
        new NoopJobWakeupService(),
        recurringScheduler,
        new DefaultJobInvocationResolver(),
        new JobPayloadInputValidator(),
        null,
        null,
        null,
        classPolicy,
        eventPublisher,
        null,
        Clock.fixed(Instant.parse("2026-05-27T12:00:00Z"), ZoneOffset.UTC),
        true,
        resourcePermitStore,
        null,
        new JakartaAfterCommitRegistrar(),
        new DefaultErrorSanitizer());
  }

  private static JobInvocation sendInvoiceInvocation() {
    return new JobInvocation(
        TARGET, "sendInvoice", "(Ljava/lang/String;)V", true, List.of("inv_123"), null);
  }

  @Test
  void enqueueInvocation_persistsThePreResolvedInvocation() {
    service.enqueueInvocation(sendInvoiceInvocation()).submit();

    ArgumentCaptor<JobEntity> captor = ArgumentCaptor.forClass(JobEntity.class);
    verify(jobCrudStore).create(captor.capture());
    JobEntity job = captor.getValue();
    assertEquals(TARGET, job.getPayload().target());
    assertEquals("sendInvoice", job.getPayload().method());
    assertEquals(List.of("inv_123"), job.getPayload().args());
  }

  @Test
  void scheduleInvocation_appliesTheDelay() {
    service.scheduleInvocation(Duration.ofMinutes(5), sendInvoiceInvocation()).submit();

    ArgumentCaptor<JobEntity> captor = ArgumentCaptor.forClass(JobEntity.class);
    verify(jobCrudStore).create(captor.capture());
    assertEquals(Instant.parse("2026-05-27T12:05:00Z"), captor.getValue().getScheduledTime());
  }

  @Test
  void scheduleRecurringInvocation_persistsThePreResolvedInvocation() {
    service
        .scheduleRecurringInvocation("0 0 12 * * ?", ZoneId.of("UTC"), sendInvoiceInvocation())
        .submit();

    ArgumentCaptor<RecurringJobDefinition> captor =
        ArgumentCaptor.forClass(RecurringJobDefinition.class);
    verify(recurringJobStore).createRecurring(captor.capture(), any());
    assertEquals(TARGET, captor.getValue().payload().target());
    assertEquals("sendInvoice", captor.getValue().payload().method());
    assertEquals("(Ljava/lang/String;)V", captor.getValue().payload().methodDescriptor());
    assertEquals(List.of("inv_123"), captor.getValue().payload().args());
  }

  @Test
  void builderOptions_delegateToTheLambdaBuilder() {
    service
        .enqueueInvocation(sendInvoiceInvocation())
        .withPriority(JobPriority.HIGH)
        .withBusinessKey("invoice-42")
        .withTags("billing")
        .submit();

    ArgumentCaptor<JobEntity> captor = ArgumentCaptor.forClass(JobEntity.class);
    verify(jobCrudStore).create(captor.capture());
    JobEntity job = captor.getValue();
    assertEquals(JobPriority.HIGH, job.getPriority());
    assertEquals("invoice-42", job.getBusinessKey());
  }

  @Test
  void invocationBuilderRejectsBusinessKeyOutsideThePortableContract() {
    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> service.enqueueInvocation(sendInvoiceInvocation()).withBusinessKey("invoice-😀"));

    assertEquals(
        "Business key must contain only printable ASCII characters (U+0020-U+007E)",
        exception.getMessage());
  }

  @Test
  void then_chainsASecondInvocationStep() {
    JobInvocation next =
        new JobInvocation(
            TARGET, "sendInvoice", "(Ljava/lang/String;)V", true, List.of("inv_2"), null);

    service.enqueueInvocation(sendInvoiceInvocation()).then(next).submit();

    ArgumentCaptor<JobEntity> captor = ArgumentCaptor.forClass(JobEntity.class);
    verify(jobCrudStore, atLeastOnce()).create(captor.capture());
    List<JobEntity> created = captor.getAllValues();
    assertEquals(2, created.size(), "head job plus one chain step");
    assertEquals(List.of("inv_2"), created.get(1).getPayload().args());
  }

  @Test
  void invocationCondition_persistsAsCustomConditionPayload() {
    JobInvocation predicate =
        new JobInvocation(TARGET, "wasPaid", "(Ljava/lang/Object;)Z", true, List.of(), null);
    WorkflowCondition condition = service.invocationCondition(predicate);
    assertEquals(WorkflowCondition.ConditionType.CUSTOM, condition.type());

    service
        .enqueueInvocation(sendInvoiceInvocation())
        .when(condition, sendInvoiceInvocation())
        .submit();

    ArgumentCaptor<WorkflowConditionEntity> captor =
        ArgumentCaptor.forClass(WorkflowConditionEntity.class);
    verify(workflowConditionStore).saveCondition(captor.capture());
    WorkflowConditionEntity entity = captor.getValue();
    assertEquals(WorkflowCondition.ConditionType.CUSTOM, entity.getConditionType());
    assertNotNull(entity.getConditionExpression());
    Assertions.assertTrue(
        entity.getConditionExpression().contains("wasPaid"),
        "condition expression must persist the invocation's payload JSON");
  }

  @Test
  @SuppressWarnings("unchecked")
  void invocationBatch_persistsOneChildPerItemFromTheFactory() {
    service
        .enqueueInvocationBatch("invoices")
        .forEach(
            List.of("inv_1", "inv_2"),
            id ->
                new JobInvocation(
                    TARGET, "sendInvoice", "(Ljava/lang/String;)V", true, List.of(id), null))
        .withResource("  gateway  ")
        .withMaxRetries(4)
        .withTimeout(Duration.ofMinutes(45))
        .withCallbackOptions(JobOptions.defaults().withTimeout(Duration.ofHours(1)))
        .thenOnBatchSuccess(sendInvoiceInvocation())
        .withBackoff(BackoffPolicy.FIXED, Duration.ofSeconds(3))
        .submit();

    ArgumentCaptor<List<JobEntity>> captor = ArgumentCaptor.forClass(List.class);
    verify(jobBulkStore).bulkInsert(captor.capture());
    List<JobEntity> children = captor.getValue();
    assertEquals(2, children.size());
    assertEquals(List.of("inv_1"), children.get(0).getPayload().args());
    assertEquals(List.of("inv_2"), children.get(1).getPayload().args());
    children.forEach(child -> assertEquals("gateway", child.getResourceName()));
    children.forEach(child -> assertEquals(2700, child.getTimeoutSec()));
    ArgumentCaptor<JobEntity> createdCaptor = ArgumentCaptor.forClass(JobEntity.class);
    verify(jobCrudStore, Mockito.times(2)).create(createdCaptor.capture());
    assertEquals(3600, createdCaptor.getAllValues().get(1).getTimeoutSec());
    assertEquals(4, children.get(0).getMaxRetries());
    assertEquals(BackoffPolicy.FIXED, children.get(0).getBackoffPolicy());
    assertEquals(3_000, children.get(0).getBackoffParamMs());
  }

  @Test
  void classPolicy_gatesInvocationSubmissions() {
    DefaultJobCreationService gated = newCreationService(className -> false);
    DefaultInvocationSubmissionService gatedService =
        new DefaultInvocationSubmissionService(gated, new DefaultJobInvocationResolver());

    assertThrows(
        SecurityException.class,
        () -> gatedService.enqueueInvocation(sendInvoiceInvocation()).submit());
  }

  @Test
  @SuppressWarnings("unchecked")
  void invocationStreamingBatch_persistsChildrenInChunksFromTheFactory() {
    service
        .invocationStreamingBatch("stream")
        .fromStream(Stream.of("inv_1", "inv_2", "inv_3"))
        .withChunkSize(2)
        .process(
            id ->
                new JobInvocation(
                    TARGET, "sendInvoice", "(Ljava/lang/String;)V", true, List.of(id), null))
        .withResource("  gateway  ")
        .withMaxRetries(2)
        .withTimeout(Duration.ofMinutes(45))
        .withCallbackOptions(JobOptions.defaults().withTimeout(Duration.ofHours(1)))
        .thenOnBatchSuccess(sendInvoiceInvocation())
        .withBackoff(BackoffPolicy.EXPONENTIAL, Duration.ofMillis(500))
        .start();

    ArgumentCaptor<List<JobEntity>> captor = ArgumentCaptor.forClass(List.class);
    verify(jobBulkStore, Mockito.times(2)).bulkInsert(captor.capture());
    List<List<JobEntity>> chunks = captor.getAllValues();
    assertEquals(2, chunks.get(0).size());
    assertEquals(1, chunks.get(1).size());
    assertEquals(List.of("inv_1"), chunks.get(0).get(0).getPayload().args());
    assertEquals(List.of("inv_3"), chunks.get(1).get(0).getPayload().args());
    chunks.forEach(
        chunk -> chunk.forEach(child -> assertEquals("gateway", child.getResourceName())));
    chunks.forEach(chunk -> chunk.forEach(child -> assertEquals(2700, child.getTimeoutSec())));
    ArgumentCaptor<JobEntity> createdCaptor = ArgumentCaptor.forClass(JobEntity.class);
    verify(jobCrudStore, Mockito.times(2)).create(createdCaptor.capture());
    assertEquals(3600, createdCaptor.getAllValues().get(1).getTimeoutSec());
    assertEquals(2, chunks.get(0).get(0).getMaxRetries());
    assertEquals(BackoffPolicy.EXPONENTIAL, chunks.get(0).get(0).getBackoffPolicy());
    assertEquals(500, chunks.get(0).get(0).getBackoffParamMs());
  }

  @Test
  void chunkFailure_emitsBestEffortEventAndPropagates() {
    List<Object> events = new CopyOnWriteArrayList<>();
    InternalEventPublisher publisher = new InternalEventPublisher() {};
    publisher.addListener(events::add);
    DefaultInvocationSubmissionService failing =
        new DefaultInvocationSubmissionService(
            newCreationService(null, publisher), new DefaultJobInvocationResolver());
    Mockito.doThrow(new RuntimeException("boom")).when(jobBulkStore).bulkInsert(any());

    assertThrows(
        RuntimeException.class,
        () ->
            failing
                .invocationStreamingBatch("stream")
                .fromStream(Stream.of("inv_1"))
                .process(
                    id ->
                        new JobInvocation(
                            TARGET,
                            "sendInvoice",
                            "(Ljava/lang/String;)V",
                            true,
                            List.of(id),
                            null))
                .start());

    BatchChunkFailureEvent event =
        events.stream()
            .filter(BatchChunkFailureEvent.class::isInstance)
            .map(BatchChunkFailureEvent.class::cast)
            .findFirst()
            .orElseThrow();
    assertEquals(0, event.getChunkIndex());
    assertEquals(1, event.getChunkSize());
    assertEquals(RuntimeException.class.getName() + ": boom", event.getFailureReason());
  }

  @Test
  void chunkFailure_redactsCredentialsAndEmail() {
    List<Object> events = new CopyOnWriteArrayList<>();
    InternalEventPublisher publisher = new InternalEventPublisher() {};
    publisher.addListener(events::add);
    DefaultInvocationSubmissionService failing =
        new DefaultInvocationSubmissionService(
            newCreationService(null, publisher), new DefaultJobInvocationResolver());
    Mockito.doThrow(
            new RuntimeException("jdbc:mysql://user:hunter2@localhost/db person@example.com"))
        .when(jobBulkStore)
        .bulkInsert(any());

    assertThrows(
        RuntimeException.class,
        () ->
            failing
                .invocationStreamingBatch("stream")
                .fromStream(Stream.of("inv_1"))
                .process(
                    id ->
                        new JobInvocation(
                            TARGET,
                            "sendInvoice",
                            "(Ljava/lang/String;)V",
                            true,
                            List.of(id),
                            null))
                .start());

    BatchChunkFailureEvent event =
        events.stream()
            .filter(BatchChunkFailureEvent.class::isInstance)
            .map(BatchChunkFailureEvent.class::cast)
            .findFirst()
            .orElseThrow();
    assertEquals(0, event.getChunkIndex());
    assertEquals(1, event.getChunkSize());
    assertTrue(event.getFailureReason().contains("***REDACTED***"));
    assertFalse(event.getFailureReason().contains("hunter2"));
    assertFalse(event.getFailureReason().contains("person@example.com"));
  }

  @Test
  void chunkFailure_withoutMessage_usesExceptionClassNameAsFailureReason() {
    List<Object> events = new CopyOnWriteArrayList<>();
    InternalEventPublisher publisher = new InternalEventPublisher() {};
    publisher.addListener(events::add);
    DefaultInvocationSubmissionService failing =
        new DefaultInvocationSubmissionService(
            newCreationService(null, publisher), new DefaultJobInvocationResolver());
    Mockito.doThrow(new RuntimeException()).when(jobBulkStore).bulkInsert(any());

    assertThrows(
        RuntimeException.class,
        () ->
            failing
                .invocationStreamingBatch("stream")
                .fromStream(Stream.of("inv_1"))
                .process(
                    id ->
                        new JobInvocation(
                            TARGET,
                            "sendInvoice",
                            "(Ljava/lang/String;)V",
                            true,
                            List.of(id),
                            null))
                .start());

    BatchChunkFailureEvent event =
        events.stream()
            .filter(BatchChunkFailureEvent.class::isInstance)
            .map(BatchChunkFailureEvent.class::cast)
            .findFirst()
            .orElseThrow();
    assertEquals(RuntimeException.class.getName(), event.getFailureReason());
  }

  private static JobEntity persist(InvocationOnMock invocation) {
    JobEntity job = invocation.getArgument(0);
    if (job.getId() == null) {
      job.setId(UUID.randomUUID());
    }
    return job;
  }
}
