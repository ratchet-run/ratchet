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
package run.ratchet.ri.cdi;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.JobHandle;
import run.ratchet.api.NodeTagFilter;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.Recurring;
import run.ratchet.api.RecurringJobBuilder;
import run.ratchet.api.RecurringMisfirePolicy;
import run.ratchet.api.RecurringOverlapPolicy;
import run.ratchet.ri.core.PollerScheduler;
import run.ratchet.ri.core.RecurringJobExecutor;
import run.ratchet.ri.core.SingletonLease;
import run.ratchet.ri.core.internal.DefaultRecurringScheduler;
import run.ratchet.ri.core.internal.ExecutionObserver;
import run.ratchet.ri.core.internal.RecurringAnnotationMaintenanceService;
import run.ratchet.ri.core.internal.RecurringRegistrationState;
import run.ratchet.ri.core.internal.SingletonLeaseService;
import run.ratchet.ri.payload.JobPayloadFactory;
import run.ratchet.spi.ExecutorProvider;
import run.ratchet.spi.InvocationSubmissionService;
import run.ratchet.store.spi.JobBatchStatusStore;
import run.ratchet.store.spi.JobBulkStore;
import run.ratchet.store.spi.LockStore;
import run.ratchet.store.spi.RecurringClaim;
import run.ratchet.store.spi.RecurringClaimScan;
import run.ratchet.store.spi.RecurringExecutionPlan;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.store.spi.RecurringJobStore;

/** Several nodes with different code on one store, with the real registration and scheduler. */
class RecurringNodesTest {

  private static final String CRON = "0 * * * * ?";
  private static final String TAG = RecurringJobStore.ANNOTATION_TAG;
  private static final Instant START = Instant.parse("2026-05-12T12:00:00Z");

  /** A poll can come up to a second after the run is due. */
  private static final Duration A_BIT_MORE_THAN_3_MINUTES = Duration.ofSeconds(185);

  private final Timeline time = new Timeline();
  private final SharedStore shared = new SharedStore();
  private final List<LogRecord> logs = new ArrayList<>();
  private final Logger logger = Logger.getLogger(RecurringJobProcessor.class.getName());
  private final Handler handler =
      new Handler() {
        @Override
        public void publish(LogRecord entry) {
          logs.add(entry);
        }

        @Override
        public void flush() {}

        @Override
        public void close() {}
      };

  @BeforeEach
  void captureLogs() {
    logger.addHandler(handler);
  }

  @AfterEach
  void removeLogHandler() {
    logger.removeHandler(handler);
  }

  @Test
  void oldNodeThatRestartsLeavesTheSchedulesOfTheNewVersionAlone() {
    new Node("new", Daily.class, Added.class).start();
    time.advance(Duration.ofMinutes(2));
    new Node("old", Daily.class).start();
    time.advance(A_BIT_MORE_THAN_3_MINUTES);

    assertEquals(Set.of("daily", "added"), shared.keys());
    assertEquals(Set.of("new"), shared.nodesThatFired("added"));
    assertEquals(minutes(1, 5), shared.timesFired("added"));
    assertEquals(minutes(1, 5), shared.timesFired("daily"));
  }

  @Test
  void twoApplicationsOnOneStoreFireTheirOwnSchedules() {
    new Node("shop", Daily.class).start();
    new Node("billing", Added.class).start();
    time.advance(A_BIT_MORE_THAN_3_MINUTES);

    assertEquals(Set.of("shop"), shared.nodesThatFired("daily"));
    assertEquals(Set.of("billing"), shared.nodesThatFired("added"));
    assertEquals(minutes(1, 3), shared.timesFired("daily"));
    assertEquals(minutes(1, 3), shared.timesFired("added"));
  }

  @Test
  void scheduleOfARemovedMethodStaysStoredButNoLongerFires() {
    shared.store("removed", START.minusSeconds(60), TAG);

    new Node("node", Daily.class).start();
    time.advance(A_BIT_MORE_THAN_3_MINUTES);

    assertEquals(List.of(), shared.timesFired("removed"));
    assertEquals(Set.of("daily", "removed"), shared.keys());
    var notice = messages(Level.INFO, "removed");
    assertEquals(1, notice.size(), notice::toString);
    assertTrue(notice.get(0).contains("cancelRecurringJobByBusinessKey"), notice.get(0));
    assertEquals(minutes(1, 3), shared.timesFired("daily"));
  }

  @Test
  void methodThatIsDisabledOnThisNodeDoesNotFireHere() {
    shared.store("daily", START.minusSeconds(60), TAG);

    new Node("node", DisabledDaily.class).start();
    time.advance(A_BIT_MORE_THAN_3_MINUTES);

    assertEquals(List.of(), shared.timesFired("daily"));
    assertEquals(Set.of("daily"), shared.keys());
  }

  @Test
  void cleanupDeletesUndeclaredSchedulesOnlyWhenItIsTurnedOn() {
    shared.store("removed", START.minusSeconds(60), TAG);
    shared.store("code", START.plusSeconds(60));

    shared.store("broken", START.plusSeconds(60), TAG);

    new Node("node", true, Daily.class, BadCron.class).start();

    assertEquals(Set.of("daily", "code", "broken"), shared.keys());
  }

  @Test
  void scheduleCreatedInCodeFiresAtOnceNextToAnnotations() {
    shared.store("code", START);

    new Node("node", Daily.class).start();
    time.advance(Duration.ofSeconds(1));

    assertEquals(List.of(START), shared.timesFired("code"));
  }

  @Test
  void annotationSchedulesWaitUntilTheirRegistrationIsStored() {
    shared.store("daily", START, TAG);
    shared.failingKeys.add("daily");

    new Node("node", Daily.class).start();
    time.advance(Duration.ofSeconds(2));
    assertEquals(List.of(), shared.timesFired("daily"));

    shared.failingKeys.clear();
    time.advance(Duration.ofSeconds(2));
    assertEquals(List.of(START), shared.timesFired("daily"));
  }

  /** The old schedule may belong to other code, so it must not fire without its registration. */
  @Test
  void methodThatCannotBeRegisteredDoesNotStopTheOthers() {
    shared.store("added", START.minusSeconds(60), TAG);
    shared.failingKeys.add("added");

    new Node("node", true, Daily.class, Added.class).start();
    time.advance(A_BIT_MORE_THAN_3_MINUTES);

    assertEquals(minutes(1, 3), shared.timesFired("daily"));
    assertEquals(List.of(), shared.timesFired("added"));
    assertEquals(Set.of("daily", "added"), shared.keys());
    var report = messages(Level.SEVERE, "does not fire");
    assertEquals(1, report.size(), report::toString);
    assertTrue(report.get(0).contains("added"), report.get(0));
    assertFalse(report.get(0).contains("daily"), report.get(0));

    // A database that was down for longer than the first attempts must not need a restart.
    shared.failingKeys.clear();
    time.advance(Duration.ofMinutes(2));
    assertFalse(shared.timesFired("added").isEmpty(), "registration is tried again later");
  }

  /** Spring Boot and Micronaut register like this, and do not start after a failure. */
  @Test
  void registrationWithoutRetriesReportsEveryFailureAfterTryingAllMethods() {
    shared.failingKeys.addAll(Set.of("daily", "added"));
    var node = new Node("node", Daily.class, Added.class, Working.class);

    var thrown =
        assertThrows(IllegalStateException.class, () -> node.processor.registerRecurringJobs());

    assertEquals("Failed to register @Recurring jobs", thrown.getMessage());
    assertEquals("store unavailable", thrown.getCause().getMessage());
    assertEquals(1, thrown.getSuppressed().length);
    assertEquals("store unavailable", thrown.getSuppressed()[0].getMessage());
    assertEquals(3, shared.submissions);
    assertEquals(Set.of("working"), node.state.firableKeys());

    shared.failingKeys.clear();
    assertTrue(node.processor.registerRecurringJobs());
    assertEquals(Set.of("daily", "added", "working"), node.state.firableKeys());
  }

  @Test
  void stoppedNodeGivesUpItsRegistration() {
    shared.failingKeys.add("daily");
    var node = new Node("node", Daily.class);
    node.start();
    time.advance(Duration.ofMinutes(1));

    node.scheduler.stop();
    int attempts = shared.submissions;
    time.advance(Duration.ofMinutes(5));

    assertEquals(attempts, shared.submissions);
    assertEquals(0, time.waiting(), "nothing is scheduled any more");
  }

  /** The node that may fire nothing must not keep the lease away from the node that may. */
  @Test
  void nodeWithoutDeclarationsDoesNotHoldUpTheDeclaringNode() {
    new Node("idle").start();
    new Node("busy", Daily.class).start();
    // Both nodes poll at the same moment. The idle one comes first and has the lease.
    shared.duringScan = time::runWaitingTasks;
    time.advance(Duration.ofMinutes(10).plusSeconds(5));

    assertEquals(minutes(1, 10), shared.timesFired("daily"));
    assertEquals(Set.of("busy"), shared.nodesThatFired("daily"));
    assertTrue(shared.refusedLeases > 0, "the nodes never competed");
    assertTrue(shared.longestDelay.compareTo(Duration.ofSeconds(3)) < 0, "" + shared.longestDelay);
    assertTrue(shared.scans.get("idle") < 15, "the idle node polls " + shared.scans);
  }

  private static List<Instant> minutes(int first, int last) {
    List<Instant> times = new ArrayList<>();
    for (int minute = first; minute <= last; minute++) {
      times.add(START.plus(Duration.ofMinutes(minute)));
    }
    return times;
  }

  private List<String> messages(Level level, String text) {
    return logs.stream()
        .filter(entry -> entry.getLevel().equals(level) && entry.getMessage().contains(text))
        .map(LogRecord::getMessage)
        .toList();
  }

  /** One scheduler node: its own code and its own state, on the shared store and clock. */
  private final class Node {
    final ScheduledExecutorService threads = time.executor();
    final RecurringRegistrationState state = new RecurringRegistrationState();
    final RecurringJobProcessor processor;
    final DefaultRecurringScheduler scheduler;

    Node(String name, Class<?>... beans) {
      this(name, false, beans);
    }

    Node(String name, boolean deleteUndeclared, Class<?>... beans) {
      var maintenance = mock(RecurringAnnotationMaintenanceService.class);
      when(maintenance.cancelOrphanedRecurringAnnotationJobs(any(), any()))
          .thenAnswer(call -> shared.deleteUndeclared(call.getArgument(0)));
      processor =
          new RecurringJobProcessor(
              shared.submissions(),
              mock(JobBatchStatusStore.class),
              maintenance,
              mock(RecurringMethodInvoker.class),
              null,
              state,
              RatchetOptions.builder()
                  .recurring(recurring -> recurring.deleteUndeclaredOnStartup(deleteUndeclared))
                  .build(),
              Set.of(beans),
              time,
              shared.store,
              Function.identity());
      var executors = mock(ExecutorProvider.class);
      when(executors.getScheduledExecutor()).thenReturn(threads);
      RecurringJobProcessorRegistrationTest.inject(processor, "executorProvider", executors);
      scheduler =
          new DefaultRecurringScheduler(
              shared.store,
              shared.leases(name),
              () -> name,
              new RecurringJobExecutor(
                  mock(JobBulkStore.class),
                  shared.store,
                  state,
                  () -> NodeTagFilter.NONE,
                  mock(ExecutionObserver.class),
                  time),
              state,
              mock(PollerScheduler.class),
              time,
              300);
    }

    void start() {
      processor.startRegistration();
      time.runWaitingTasks();
      scheduler.init(threads);
    }
  }

  private record Firing(String key, String node, Instant scheduled) {}

  private record Master(RecurringJobDefinition definition, Set<String> tags) {}

  private final class SharedStore {
    final RecurringJobStore store = mock(RecurringJobStore.class);
    final Map<String, Master> masters = new LinkedHashMap<>();
    final List<Firing> firings = new ArrayList<>();
    final Set<String> failingKeys = new HashSet<>();
    final Map<String, Integer> scans = new LinkedHashMap<>();
    final Map<UUID, String> claimedBy = new HashMap<>();
    Runnable duringScan = () -> {};
    Duration longestDelay = Duration.ZERO;
    String leaseOwner;
    int refusedLeases;
    int submissions;

    SharedStore() {
      when(store.claimRecurringExecutions(anyInt(), anyString(), any(), any(), any(), any()))
          .thenAnswer(
              call -> {
                String node = call.getArgument(1);
                scans.merge(node, 1, Integer::sum);
                duringScan.run();
                Predicate<RecurringJobDefinition> accept = call.getArgument(5);
                var claims =
                    eligible(call.getArgument(3))
                        .filter(master -> !master.nextFire().isAfter(time.instant()))
                        .filter(accept)
                        .limit(call.<Integer>getArgument(0))
                        .map(
                            master -> {
                              UUID token = UUID.randomUUID();
                              claimedBy.put(token, node);
                              return new RecurringClaim(master, token);
                            })
                        .toList();
                return new RecurringClaimScan(claims, List.of(), null);
              });
      when(store.findEarliestRecurringNextFire(any()))
          .thenAnswer(
              call ->
                  eligible(call.getArgument(0))
                      .map(RecurringJobDefinition::nextFire)
                      .min(Comparator.naturalOrder()));
      when(store.findRecurringAnnotationKeys())
          .thenAnswer(
              call ->
                  masters.entrySet().stream()
                      .filter(master -> master.getValue().tags().contains(TAG))
                      .map(Map.Entry::getKey)
                      .collect(Collectors.toSet()));
      when(store.findRecurringByBusinessKey(anyString()))
          .thenAnswer(
              call ->
                  Optional.ofNullable(masters.get(call.<String>getArgument(0)))
                      .map(Master::definition));
      doAnswer(
              call -> {
                call.<List<RecurringExecutionPlan>>getArgument(0).forEach(this::commit);
                return Set.of();
              })
          .when(store)
          .commitRecurringExecutions(any());
    }

    private Stream<RecurringJobDefinition> eligible(Set<String> annotationKeys) {
      return masters.entrySet().stream()
          .filter(
              master ->
                  !master.getValue().tags().contains(TAG)
                      || annotationKeys.contains(master.getKey()))
          .map(master -> master.getValue().definition());
    }

    private void commit(RecurringExecutionPlan plan) {
      var definition = plan.claim().definition();
      String key = definition.businessKey();
      for (var child : plan.children()) {
        firings.add(new Firing(key, claimedBy.get(plan.claim().token()), child.getScheduledTime()));
      }
      var delay = Duration.between(definition.nextFire(), time.instant());
      if (delay.compareTo(longestDelay) > 0) longestDelay = delay;
      store(key, plan.nextFire(), masters.get(key).tags().toArray(String[]::new));
    }

    void store(String key, Instant nextFire, String... tags) {
      var existing = masters.get(key);
      UUID id = existing == null ? UUID.randomUUID() : existing.definition().id();
      masters.put(key, new Master(definition(id, key, nextFire), Set.of(tags)));
    }

    int deleteUndeclared(Set<String> declared) {
      int before = masters.size();
      masters
          .entrySet()
          .removeIf(
              master ->
                  master.getValue().tags().contains(TAG) && !declared.contains(master.getKey()));
      return before - masters.size();
    }

    /** Stores a schedule as job creation does: a new one, or the same one with its next run. */
    InvocationSubmissionService submissions() {
      var service = mock(InvocationSubmissionService.class);
      when(service.scheduleRecurringInvocation(anyString(), any(), any()))
          .thenAnswer(
              call -> {
                var builder = mock(RecurringJobBuilder.class, RETURNS_SELF);
                when(builder.submit())
                    .thenAnswer(
                        submit -> {
                          submissions++;
                          var key = ArgumentCaptor.forClass(String.class);
                          verify(builder).withBusinessKey(key.capture());
                          if (failingKeys.contains(key.getValue())) {
                            throw new IllegalStateException("store unavailable");
                          }
                          var existing = masters.get(key.getValue());
                          store(
                              key.getValue(),
                              existing == null
                                  ? time.instant().plusSeconds(60)
                                  : existing.definition().nextFire(),
                              TAG);
                          UUID id = masters.get(key.getValue()).definition().id();
                          return (JobHandle) () -> id;
                        });
                return builder;
              });
      return service;
    }

    SingletonLeaseService leases(String node) {
      var locks = mock(LockStore.class);
      doAnswer(
              call -> {
                leaseOwner = null;
                return null;
              })
          .when(locks)
          .unlock(anyString(), anyString());
      var leases = mock(SingletonLeaseService.class);
      when(leases.tryAcquire(anyString(), any()))
          .thenAnswer(
              call -> {
                if (leaseOwner != null) {
                  refusedLeases++;
                  return Optional.empty();
                }
                leaseOwner = node;
                return Optional.of(new SingletonLease(locks, "recurringScheduler", node));
              });
      return leases;
    }

    Set<String> keys() {
      return Set.copyOf(masters.keySet());
    }

    List<Instant> timesFired(String key) {
      return firings.stream()
          .filter(firing -> firing.key().equals(key))
          .map(Firing::scheduled)
          .toList();
    }

    Set<String> nodesThatFired(String key) {
      return firings.stream()
          .filter(firing -> firing.key().equals(key))
          .map(Firing::node)
          .collect(Collectors.toSet());
    }
  }

  /** Runs the tasks of all nodes in one thread, in the order of their times. */
  private static final class Timeline extends Clock {
    private record Task(Instant due, Runnable action) {}

    private final List<Task> tasks = new ArrayList<>();
    private Instant now = START;

    ScheduledExecutorService executor() {
      var executor = mock(ScheduledExecutorService.class);
      when(executor.schedule(any(Runnable.class), anyLong(), any()))
          .thenAnswer(call -> plan(call.getArgument(0), call.getArgument(1), call.getArgument(2)));
      when(executor.scheduleWithFixedDelay(any(Runnable.class), anyLong(), anyLong(), any()))
          .thenAnswer(
              call -> {
                // The lease renewal is planned in seconds and does not matter here.
                if (call.getArgument(3) == TimeUnit.SECONDS) return mock(ScheduledFuture.class);
                return plan(call.getArgument(0), call.getArgument(1), call.getArgument(3));
              });
      return executor;
    }

    private ScheduledFuture<?> plan(Runnable action, long delay, TimeUnit unit) {
      var future = mock(ScheduledFuture.class);
      var task = new Task(now.plus(delay, unit.toChronoUnit()), action);
      tasks.add(task);
      when(future.cancel(false)).thenAnswer(cancel -> tasks.remove(task));
      return future;
    }

    void advance(Duration duration) {
      Instant end = now.plus(duration);
      for (var next = next(end); next.isPresent(); next = next(end)) {
        now = next.get().due().isAfter(now) ? next.get().due() : now;
        runWaitingTasks();
      }
      now = end;
    }

    /** Also runs tasks while another one is still in progress, as a second node would. */
    void runWaitingTasks() {
      for (var next = next(now); next.isPresent(); next = next(now)) {
        tasks.remove(next.get());
        next.get().action().run();
      }
    }

    int waiting() {
      return tasks.size();
    }

    private Optional<Task> next(Instant end) {
      return tasks.stream()
          .filter(task -> !task.due().isAfter(end))
          .min(Comparator.comparing(Task::due));
    }

    @Override
    public Instant instant() {
      return now;
    }

    @Override
    public ZoneId getZone() {
      return ZoneOffset.UTC;
    }

    @Override
    public Clock withZone(ZoneId zone) {
      return Clock.fixed(now, zone);
    }
  }

  private static RecurringJobDefinition definition(UUID id, String key, Instant nextFire) {
    return new RecurringJobDefinition(
        id,
        CRON,
        "UTC",
        nextFire,
        false,
        null,
        2,
        0,
        BackoffPolicy.NONE,
        0,
        0,
        JobPayloadFactory.noop(),
        null,
        null,
        key,
        null,
        null,
        START,
        null,
        false,
        RecurringMisfirePolicy.defaults(),
        RecurringOverlapPolicy.ALLOW);
  }

  static class Daily {
    @Recurring(id = "daily", cron = CRON)
    public void run() {}
  }

  static class DisabledDaily {
    @Recurring(id = "daily", cron = CRON, enabled = false)
    public void run() {}
  }

  static class Added {
    @Recurring(id = "added", cron = CRON)
    public void run() {}
  }

  static class Working {
    @Recurring(id = "working", cron = CRON)
    public void run() {}
  }

  static class BadCron {
    @Recurring(id = "broken", cron = "every day")
    public void run() {}
  }
}
