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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

class RecurringRegistrationStateTest {

  private final RecurringRegistrationState state = new RecurringRegistrationState();

  @Test
  void nothingIsFirableBeforePublication() {
    assertEquals(Set.of(), state.firableKeys());
  }

  @Test
  void publicationReplacesTheWholeSet() {
    state.publish(Set.of("alpha", "beta"));
    state.publish(Set.of("gamma"));
    assertEquals(Set.of("gamma"), state.firableKeys());

    state.publish(Set.of());
    assertEquals(Set.of(), state.firableKeys());
  }

  @Test
  void laterChangesToThePublishedSetHaveNoEffect() {
    var keys = new HashSet<>(Set.of("alpha"));
    state.publish(keys);
    keys.add("beta");

    assertEquals(Set.of("alpha"), state.firableKeys());
  }

  /** The scheduler may sleep until a far schedule, so it must hear about new keys, and see them. */
  @Test
  void onlyAChangedSetWakesTheScheduler() {
    List<Set<String>> seen = new ArrayList<>();
    state.schedulerStarted(() -> seen.add(state.firableKeys()));

    state.publish(Set.of());
    state.publish(Set.of("alpha"));
    state.publish(Set.of("alpha"));
    state.publish(Set.of());

    assertEquals(List.of(Set.of("alpha"), Set.of()), seen);
  }

  @Test
  void aStoppedSchedulerIsNotWoken() {
    List<String> wakeUps = new ArrayList<>();
    state.schedulerStarted(() -> wakeUps.add("woken"));
    assertFalse(state.isStopped());

    state.schedulerStopped();
    state.publish(Set.of("alpha"));

    assertTrue(state.isStopped());
    assertEquals(List.of(), wakeUps);
  }
}
