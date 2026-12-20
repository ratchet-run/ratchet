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

import java.time.Duration;
import java.util.HashMap;
import java.util.UUID;
import java.util.function.LongSupplier;

/** Decides how to log a stored row that fails again on every poll. */
public final class RepeatedRowFailures {
  private static final Duration WINDOW = Duration.ofMinutes(10);
  public static final int LIMIT = 100;

  public enum Report {
    FIRST,
    REPEATED,
    LIMIT_REACHED,
    UNLISTED
  }

  private final LongSupplier nanoTime;
  private final HashMap<UUID, Class<?>> failures = new HashMap<>();
  private long windowStart;
  private boolean overflow;

  public RepeatedRowFailures() {
    this(System::nanoTime);
  }

  public RepeatedRowFailures(LongSupplier nanoTime) {
    this.nanoTime = nanoTime;
  }

  public Report report(UUID id, Class<?> failure) {
    long now = nanoTime.getAsLong();
    if (failures.isEmpty() || now - windowStart >= WINDOW.toNanos()) {
      failures.clear();
      windowStart = now;
      overflow = false;
    }
    if (failures.size() == LIMIT && !failures.containsKey(id)) {
      if (overflow) {
        return Report.UNLISTED;
      }
      overflow = true;
      return Report.LIMIT_REACHED;
    }
    return failures.put(id, failure) == failure ? Report.REPEATED : Report.FIRST;
  }
}
