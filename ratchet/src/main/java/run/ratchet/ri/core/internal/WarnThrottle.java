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

import java.util.HashMap;
import java.util.Map;
import java.util.function.LongSupplier;

/** Allows one warning per subject in each {@link ReleaseRetries#WARN_INTERVAL}. */
public final class WarnThrottle {
  private static final int MAX_SUBJECTS = 1000;

  private final LongSupplier clock;
  private final Map<String, Long> warned = new HashMap<>();

  public WarnThrottle(LongSupplier clock) {
    this.clock = clock;
  }

  public synchronized boolean allow(String subject) {
    long now = clock.getAsLong();
    warned.values().removeIf(last -> now - last >= ReleaseRetries.WARN_INTERVAL.toNanos());
    // Subjects come from stored jobs, so their number has no other bound.
    return warned.size() < MAX_SUBJECTS && warned.putIfAbsent(subject, now) == null;
  }
}
