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

import java.time.Clock;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/** Wall and elapsed time, including the waits that consume elapsed time during execution. */
record ExecutionTiming(
    Clock clock, LongSupplier ticker, JobTask.RetrySleeper sleeper, ExitWait waitForExit) {
  static ExecutionTiming system(Clock clock) {
    return new ExecutionTiming(
        clock == null ? Clock.systemUTC() : clock,
        System::nanoTime,
        Thread::sleep,
        (exit, nanos) -> exit.await(nanos, TimeUnit.NANOSECONDS));
  }

  long nanoTime() {
    return ticker.getAsLong();
  }

  @FunctionalInterface
  interface ExitWait {
    boolean await(CountDownLatch exit, long nanos) throws InterruptedException;
  }
}
