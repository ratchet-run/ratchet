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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.function.Predicate;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.NodeTagFilter;
import run.ratchet.api.RecurringMisfirePolicy;
import run.ratchet.api.RecurringOverlapPolicy;
import run.ratchet.api.exception.UnsupportedEnvelopeVersionException;
import run.ratchet.ri.core.internal.ExecutionObserver;
import run.ratchet.ri.core.internal.RecurringRegistrationState;
import run.ratchet.store.spi.JobBulkStore;
import run.ratchet.store.spi.RecurringClaim;
import run.ratchet.store.spi.RecurringClaimScan;
import run.ratchet.store.spi.RecurringExecutionPlan;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.store.spi.RecurringScanPosition;
import run.ratchet.store.spi.UnreadableRecurringJob;

/** A schedule whose cron or zone this node cannot use must not stop or flood the recurring poll. */
class RecurringJobExecutorUnusableScheduleTest {

  private static final Instant NOW = Instant.parse("2026-05-12T12:00:00Z");
  private static final UUID GOOD = new UUID(0, 99);

  private final List<RecurringJobDefinition> due = new ArrayList<>();
  private final List<UUID> fired = new ArrayList<>();
  private final RecurringJobStore store = mock(RecurringJobStore.class);
  private final ExecutionObserver observer = mock(ExecutionObserver.class);
  private RecurringJobExecutor executor;

  @BeforeEach
  void setUp() {
    // Refused rows stay at the front in claim order until a commit changes them.
    when(store.claimRecurringExecutions(anyInt(), anyString(), any(), any(), any(), any()))
        .thenAnswer(
            call -> {
              Predicate<RecurringJobDefinition> accept = call.getArgument(5);
              var claims =
                  due.stream()
                      .filter(accept)
                      .limit(call.<Integer>getArgument(0))
                      .map(master -> new RecurringClaim(master, null))
                      .toList();
              return new RecurringClaimScan(claims, List.of(), null);
            });
    doAnswer(
            call -> {
              List<RecurringExecutionPlan> plans = call.getArgument(0);
              plans.stream()
                  .map(RecurringExecutionPlan::claim)
                  .map(RecurringClaim::definition)
                  .forEach(
                      definition -> {
                        fired.add(definition.id());
                        due.remove(definition);
                      });
              return Set.of();
            })
        .when(store)
        .commitRecurringExecutions(any());
    executor =
        new RecurringJobExecutor(
            mock(JobBulkStore.class),
            store,
            new RecurringRegistrationState(),
            () -> NodeTagFilter.NONE,
            observer,
            Clock.fixed(NOW, ZoneOffset.UTC));
  }

  @ParameterizedTest
  @CsvSource({"not a cron, UTC", "0 0 12 * * ?, Mars/Olympus_Mons"})
  void aFullPageOfUnusableSchedulesDoesNotHideAGoodOne(String cron, String zone) {
    due.add(schedule(new UUID(0, 1), cron, zone));
    due.add(schedule(new UUID(0, 2), cron, zone));
    due.add(schedule(GOOD, "0 0 12 * * ?", "UTC"));

    for (int poll = 0; poll < 5; poll++) executor.process(2, "node-A");

    assertEquals(List.of(GOOD), fired);
  }

  @Test
  void anUnusableScheduleIsNotLoggedOnEveryPoll() {
    due.add(schedule(new UUID(0, 1), "not a cron", "UTC"));
    var warnings = new ArrayList<LogRecord>();
    var handler =
        new Handler() {
          @Override
          public void publish(LogRecord entry) {
            if (entry.getLevel().intValue() >= Level.WARNING.intValue()) warnings.add(entry);
          }

          @Override
          public void flush() {}

          @Override
          public void close() {}
        };
    var logger = Logger.getLogger(RecurringJobExecutor.class.getName());
    logger.addHandler(handler);
    try {
      for (int poll = 0; poll < 5; poll++) executor.process(2, "node-A");
    } finally {
      logger.removeHandler(handler);
    }

    assertEquals(1, warnings.size());
  }

  @Test
  void invalidStoredExecutionTargetDoesNotBlockAGoodSchedule() {
    due.add(schedule(new UUID(0, 1), "0 0 12 * * ?", "UTC", "   "));
    due.add(schedule(GOOD, "0 0 12 * * ?", "UTC"));

    assertEquals(1, executor.process(1, "node-A"));
    assertEquals(List.of(GOOD), fired);
  }

  @Test
  void resumesAfterBoundedScanAndRestartsAtFrontAfterFailure() {
    var position = new RecurringScanPosition(2, NOW, GOOD);
    var partial = new RecurringClaimScan(List.of(), List.of(), position);
    doReturn(partial)
        .doThrow(new IllegalStateException("claim failed"))
        .doReturn(partial)
        .when(store)
        .claimRecurringExecutions(anyInt(), anyString(), any(), any(), any(), any());

    executor.process(2, "node-A");
    assertThrows(IllegalStateException.class, () -> executor.process(2, "node-A"));
    executor.process(2, "node-A");

    var order = inOrder(store);
    order
        .verify(store)
        .claimRecurringExecutions(eq(2), eq("node-A"), any(), any(), isNull(), any());
    order
        .verify(store)
        .claimRecurringExecutions(eq(2), eq("node-A"), any(), any(), eq(position), any());
    order
        .verify(store)
        .claimRecurringExecutions(eq(2), eq("node-A"), any(), any(), isNull(), any());
  }

  @Test
  void countsNewerEnvelopeOnEveryPollEvenWhenWrapped() {
    var cause = new IllegalStateException(new UnsupportedEnvelopeVersionException(2, 1));
    var unreadable = new UnreadableRecurringJob(GOOD, "key", cause);
    doReturn(new RecurringClaimScan(List.of(), List.of(unreadable), null))
        .when(store)
        .claimRecurringExecutions(anyInt(), anyString(), any(), any(), any(), any());

    for (int poll = 0; poll < 5; poll++) executor.process(2, "node-A");

    verify(observer, times(5)).recordEnvelopeVersionSkew(GOOD, 2, 1);
  }

  private static RecurringJobDefinition schedule(UUID id, String cron, String zone) {
    return schedule(id, cron, zone, null);
  }

  private static RecurringJobDefinition schedule(UUID id, String cron, String zone, String target) {
    return new RecurringJobDefinition(
        id,
        cron,
        zone,
        NOW.minusSeconds(5),
        false,
        null,
        2,
        0,
        BackoffPolicy.NONE,
        0,
        0,
        null,
        null,
        null,
        "key-" + id,
        null,
        target,
        NOW,
        null,
        false,
        RecurringMisfirePolicy.defaults(),
        RecurringOverlapPolicy.ALLOW);
  }
}
