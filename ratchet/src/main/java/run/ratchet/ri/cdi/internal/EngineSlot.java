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
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import run.ratchet.ri.cdi.PayloadSecuritySettings;

/** The engine's owner publishes its progress here for the other CDI containers in the EAR. */
final class EngineSlot {
  enum Status {
    ACTIVE,
    STOPPING,
    RELEASED
  }

  final String appName;
  private final Thread claimingThread = Thread.currentThread();
  private volatile Status status = Status.ACTIVE;
  private volatile PayloadSecuritySettings settings;
  private volatile boolean starting;
  private volatile boolean started;
  private volatile RuntimeException failure;

  EngineSlot(String appName) {
    this.appName = appName;
  }

  Status status() {
    return status;
  }

  void publishSettings(PayloadSecuritySettings settings) {
    this.settings = Objects.requireNonNull(settings);
  }

  PayloadSecuritySettings settings() {
    return settings;
  }

  void starting() {
    starting = true;
  }

  synchronized void publishStarted() {
    if (settings == null) throw new IllegalStateException("Payload security settings are missing");
    started = true;
    starting = false;
    notifyAll();
  }

  synchronized void stopping() {
    if (status == Status.ACTIVE) {
      status = Status.STOPPING;
      notifyAll();
    }
  }

  synchronized void release(RuntimeException startupFailure) {
    if (startupFailure != null) failure = startupFailure;
    starting = false;
    status = Status.RELEASED;
    notifyAll();
  }

  synchronized boolean isStarted() {
    if (failure != null) throw failure;
    if (status != Status.ACTIVE) throw new IllegalStateException("Ratchet has stopped");
    return started;
  }

  synchronized void awaitStarted(Duration timeout) {
    long remaining = timeout.toNanos();
    long deadline = System.nanoTime() + remaining;
    while (!isStarted()) {
      if (!starting && Thread.currentThread() == claimingThread) {
        throw new IllegalStateException(
            """
            Ratchet cannot wait here for the web module that runs the engine, because this thread \
            must start that module first. Let each web module's listener start Ratchet, or call \
            RatchetLifecycle.start() only from the web module that starts first. On Payara, \
            deploying the EAR with fish.payara.ear-combined-cdi-deployment=true or adding an EJB \
            module gives the application one CDI container.\
            """);
      }
      if (remaining <= 0) {
        throw new IllegalStateException("Timed out waiting for Ratchet startup in " + appName);
      }
      try {
        TimeUnit.NANOSECONDS.timedWait(this, remaining);
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(
            "Interrupted while waiting for Ratchet startup", interrupted);
      }
      remaining = deadline - System.nanoTime();
    }
  }
}
