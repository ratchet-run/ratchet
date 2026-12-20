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

import static org.mockito.AdditionalMatchers.not;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.ArgumentMatchers.notNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import org.jboss.logging.Logger;
import org.junit.jupiter.api.Test;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.RecurringMisfirePolicy;
import run.ratchet.api.RecurringOverlapPolicy;
import run.ratchet.api.exception.KeyNotFoundException;
import run.ratchet.api.exception.UnsupportedEnvelopeVersionException;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.store.spi.UnreadableRecurringJob;

class RecurringScheduleLogTest {
  private static final String HINT = "JobSchedulerService.cancelRecurringJobByBusinessKey";
  private static final UUID ID = new UUID(0, 1);
  private final Logger logger = mock(Logger.class);
  private final AtomicLong nanos = new AtomicLong();
  private final RecurringScheduleLog log = new RecurringScheduleLog(logger, nanos::get);

  @Test
  void repeatsAtDebugUntilTheWindowEndsWithoutQuotingStoredValues() {
    var master =
        new RecurringJobDefinition(
            ID,
            "bad cron",
            "UTC",
            Instant.EPOCH,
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
            "key",
            null,
            null,
            Instant.EPOCH,
            null,
            false,
            RecurringMisfirePolicy.defaults(),
            RecurringOverlapPolicy.ALLOW);
    var cause = new IllegalArgumentException("secret");
    log.unusable(master, cause);
    nanos.set(Duration.ofMinutes(10).toNanos() - 1);
    log.unusable(master, cause);
    nanos.incrementAndGet();
    log.unusable(master, cause);

    String format =
        "Recurring schedule %s (business key %s) is due, but it cannot run, because its cron"
            + " expression, time zone or another setting is not valid: %s. Other schedules still"
            + " run. If you no longer need it, cancel it with "
            + HINT
            + ".";
    verify(logger, times(2)).errorf(format, ID, "key", IllegalArgumentException.class.getName());
    verify(logger).debugf(format, ID, "key", IllegalArgumentException.class.getName());
    verifyNoMoreInteractions(logger);
  }

  @Test
  void changedExceptionClassIsAnErrorAndMissingKeyIdIsVisible() {
    log.unreadable(new UnreadableRecurringJob(ID, "key", new IllegalArgumentException("secret")));
    log.unreadable(
        new UnreadableRecurringJob(ID, "key", new KeyNotFoundException("missing key K7")));

    verify(logger)
        .errorf(contains(HINT), eq(ID), eq("key"), eq(IllegalArgumentException.class.getName()));
    verify(logger)
        .errorf(
            contains(HINT),
            eq(ID),
            eq("key"),
            eq(KeyNotFoundException.class.getName() + ": missing key K7"));
    verifyNoMoreInteractions(logger);
  }

  @Test
  void omitsCancelHintWithoutBusinessKeyOrForNewerEnvelope() {
    log.unreadable(new UnreadableRecurringJob(ID, null, new IllegalArgumentException()));
    var skew = new UnsupportedEnvelopeVersionException(2, 1);
    log.unreadable(new UnreadableRecurringJob(ID, "key", new IllegalStateException(skew)));

    verify(logger)
        .errorf(
            not(contains(HINT)), eq(ID), isNull(), eq(IllegalArgumentException.class.getName()));
    verify(logger)
        .errorf(
            not(contains(HINT)),
            eq(ID),
            eq("key"),
            eq(skew.getClass().getName() + ": " + skew.getMessage()));
    verifyNoMoreInteractions(logger);
  }

  @Test
  void namesOnlyOneHundredSchedulesAndReportsOverflowOncePerWindow() {
    for (int window = 0; window < 2; window++) {
      for (int i = 0; i < 105; i++) {
        log.unreadable(
            new UnreadableRecurringJob(new UUID(window, i), "key", new IllegalArgumentException()));
      }
      nanos.addAndGet(Duration.ofMinutes(10).toNanos());
    }

    verify(logger, times(200))
        .errorf(
            contains("cannot read it"),
            notNull(UUID.class),
            eq("key"),
            eq(IllegalArgumentException.class.getName()));
    verify(logger, times(2))
        .errorf("More than %d recurring schedules cannot run. The others are not listed.", 100);
    verifyNoMoreInteractions(logger);
  }
}
