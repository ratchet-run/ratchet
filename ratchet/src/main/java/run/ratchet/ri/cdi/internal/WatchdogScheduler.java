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
package run.ratchet.ri.cdi.internal;

import java.time.Duration;
import java.util.Timer;
import java.util.TimerTask;

@FunctionalInterface
interface WatchdogScheduler {
  Runnable schedule(Runnable task, Duration delay);

  static Runnable scheduleTimer(Runnable task, Duration delay) {
    Timer timer = new Timer("Ratchet startup watchdog", true);
    timer.schedule(
        new TimerTask() {
          @Override
          public void run() {
            task.run();
          }
        },
        delay.toMillis());
    return timer::cancel;
  }
}
