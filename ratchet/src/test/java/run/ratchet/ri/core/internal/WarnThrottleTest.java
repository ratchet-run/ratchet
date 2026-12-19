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

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class WarnThrottleTest {

  // Near the overflow of the nano clock, which has no defined origin.
  private final AtomicLong nanos = new AtomicLong(Long.MAX_VALUE - 5);
  private final WarnThrottle throttle = new WarnThrottle(nanos::get);

  @Test
  void eachSubjectIsAllowedOncePerInterval() {
    assertTrue(throttle.allow("first"));
    assertTrue(throttle.allow("second"));
    nanos.addAndGet(ReleaseRetries.WARN_INTERVAL.toNanos() - 1);
    assertFalse(throttle.allow("first"));
    nanos.addAndGet(1);
    assertTrue(throttle.allow("first"));
    assertFalse(throttle.allow("first"));
  }

  @Test
  void subjectsAreBoundedUntilOldOnesExpire() {
    for (int i = 0; i < 1000; i++) assertTrue(throttle.allow("subject " + i));
    assertFalse(throttle.allow("one too many"));
    nanos.addAndGet(ReleaseRetries.WARN_INTERVAL.toNanos());
    assertTrue(throttle.allow("one too many"));
  }
}
