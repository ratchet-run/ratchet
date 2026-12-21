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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

final class TimerStopAssertions {
  private TimerStopAssertions() {}

  static void assertStopDuringSchedule(
      ScheduledExecutorService scheduler, Runnable init, Runnable stop)
      throws InterruptedException {
    var handle = mock(ScheduledFuture.class);
    var thread = new Thread(stop);
    when(scheduler.schedule(any(Runnable.class), anyLong(), any(TimeUnit.class)))
        .thenAnswer(
            call -> {
              thread.start();
              // Give stop a chance to reach the timer lock before publishing the handle.
              long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
              while (thread.isAlive()
                  && thread.getState() != Thread.State.BLOCKED
                  && deadline - System.nanoTime() > 0) {
                Thread.sleep(1);
              }
              assertEquals(Thread.State.BLOCKED, thread.getState());
              return handle;
            });
    init.run();
    thread.join(30_000);
    assertFalse(thread.isAlive());
    verify(handle).cancel(false);
  }
}
