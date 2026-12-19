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

import java.util.function.LongSupplier;
import org.jboss.logging.Logger;

/**
 * Logs a failure that can repeat on every run of a loop. The first failure, a different kind of
 * failure, and one failure every ten minutes after that are errors with a stack trace. The rest go
 * to the debug log.
 *
 * <p>Not thread-safe. Each instance belongs to one loop whose runs never overlap.
 */
final class RepeatedFailureLog {
  private final Logger log;
  private final LongSupplier nanoTime;
  private Class<?> lastFailure;
  private long lastErrorNanos;

  RepeatedFailureLog(Logger log) {
    this(log, System::nanoTime);
  }

  RepeatedFailureLog(Logger log, LongSupplier nanoTime) {
    this.log = log;
    this.nanoTime = nanoTime;
  }

  void failed(String message, Throwable failure) {
    long now = nanoTime.getAsLong();
    if (lastFailure != failure.getClass()
        || now - lastErrorNanos >= ReleaseRetries.WARN_INTERVAL.toNanos()) {
      log.error(message, failure);
      lastFailure = failure.getClass();
      lastErrorNanos = now;
    } else {
      log.debug(message, failure);
    }
  }

  void succeeded() {
    lastFailure = null;
  }
}
