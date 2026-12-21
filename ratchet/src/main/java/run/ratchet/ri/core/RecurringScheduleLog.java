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

import java.util.UUID;
import java.util.function.LongSupplier;
import org.jboss.logging.Logger;
import run.ratchet.api.exception.PayloadEncryptionException;
import run.ratchet.ri.core.internal.JobTask;
import run.ratchet.ri.core.internal.RepeatedRowFailures;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.store.spi.UnreadableRecurringJob;

/**
 * Logs due recurring schedules that cannot run. Such a schedule stays due and is seen on every
 * poll, so it is logged as an error once per window, and only a limited number are named.
 */
final class RecurringScheduleLog {
  private static final String CANCEL =
      " If you no longer need it, cancel it with"
          + " JobSchedulerService.cancelRecurringJobByBusinessKey.";

  private final Logger log;
  private final RepeatedRowFailures failures;

  RecurringScheduleLog(Logger log) {
    this(log, System::nanoTime);
  }

  RecurringScheduleLog(Logger log, LongSupplier nanoTime) {
    this.log = log;
    this.failures = new RepeatedRowFailures(nanoTime);
  }

  void unreadable(UnreadableRecurringJob schedule) {
    report(
        schedule.id(),
        schedule.businessKey(),
        schedule.cause(),
        "Recurring schedule %s (business key %s) is due, but this node cannot read it: %s. It stays"
            + " stored and runs once a node can read it. Other schedules still run.");
  }

  void unusable(RecurringJobDefinition schedule, RuntimeException cause) {
    report(
        schedule.id(),
        schedule.businessKey(),
        cause,
        "Recurring schedule %s (business key %s) is due, but it cannot run, because its cron"
            + " expression, time zone or another setting is not valid: %s. Other schedules still"
            + " run.");
  }

  private void report(UUID id, String key, RuntimeException cause, String format) {
    var skew = JobTask.findUpgradePending(cause);
    if (skew != null) {
      cause = skew;
    } else if (key != null) {
      format += CANCEL;
    }
    // Parser messages can quote stored values. Operators need encryption key ids and versions.
    String detail = cause.getClass().getName();
    if (cause instanceof PayloadEncryptionException) {
      detail += ": " + cause.getMessage();
    }
    switch (failures.report(id, cause.getClass())) {
      case FIRST -> log.errorf(format, id, key, detail);
      case REPEATED -> log.debugf(format, id, key, detail);
      case LIMIT_REACHED ->
          log.errorf(
              "More than %d recurring schedules cannot run. The others are not listed.",
              RepeatedRowFailures.LIMIT);
      case UNLISTED -> {}
    }
  }
}
