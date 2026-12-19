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

import jakarta.enterprise.context.ApplicationScoped;
import java.util.Set;

/**
 * Holds the business keys of the {@code @Recurring} schedules this node may fire. The set is empty
 * until registration publishes what it has stored.
 */
@ApplicationScoped
public class RecurringRegistrationState {

  @SuppressWarnings("java:S3077")
  private volatile Set<String> firableKeys = Set.of();

  @SuppressWarnings("java:S3077")
  private volatile Runnable wakeUp = () -> {};

  private volatile boolean stopped;

  public Set<String> firableKeys() {
    return firableKeys;
  }

  /** Replaces the whole set, also with an empty one, and wakes the recurring scheduler. */
  public void publish(Set<String> keys) {
    Set<String> next = Set.copyOf(keys);
    if (next.equals(firableKeys)) {
      // A wake-up moves the next scan. Repeated ones could postpone it again and again.
      return;
    }
    firableKeys = next;
    wakeUp.run();
  }

  /** Tells this state how to wake the recurring scheduler. */
  public void schedulerStarted(Runnable wakeUp) {
    this.wakeUp = wakeUp;
  }

  /** The scheduler does not start again, so registration can stop too. */
  public void schedulerStopped() {
    stopped = true;
    wakeUp = () -> {};
  }

  public boolean isStopped() {
    return stopped;
  }
}
