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
package run.ratchet.tck.store;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Instant;
import java.util.Arrays;
import java.util.function.ToLongFunction;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import run.ratchet.api.JobStatus;

/** Checks analytics cutoffs against neighboring microsecond values stored by the SQL adapters. */
public abstract class AbstractSqlJobAnalyticsStoreContract
    extends AbstractJobAnalyticsStoreContract {

  private static final Instant FIRST = Instant.parse("2026-01-15T12:00:00.123456Z");
  private static final Instant SECOND = FIRST.plusNanos(1_000);
  private static final long[] OFFSETS = {
    -1_000, -1, 0, 1, 49, 50, 499, 500, 949, 950, 999, 1_000, 1_001, 1_049, 1_050, 2_000
  };

  @Test
  void pickupCountsUseStrictMicrosecondCutoffs() {
    persistRunningAt(FIRST);
    persistRunningAt(SECOND);
    var analytics = analyticsStore();

    assertAll(
        () -> assertCutoffs("stuck", analytics::countStuckJobs, false),
        () -> assertCutoffs("long-running", analytics::countLongRunningJobs, false));
  }

  protected final void assertInclusiveReadyCutoffs() {
    persistPendingAt(FIRST);
    persistPendingAt(SECOND);

    assertCutoffs("ready", analyticsStore()::countReadyJobs, true);
  }

  private void persistRunningAt(Instant pickup) {
    var job = newPendingJob();
    job.setStatus(JobStatus.RUNNING);
    job.setPickedBy("cutoff-probe-node");
    job.setPickedAt(pickup);
    var persisted = store().create(job);
    var reloaded = store().findById(persisted.getId()).orElseThrow();
    assertEquals(JobStatus.RUNNING, reloaded.getStatus());
    assertEquals(pickup, reloaded.getPickedAt());
  }

  private void persistPendingAt(Instant schedule) {
    var job = newPendingJob();
    job.setScheduledTime(schedule);
    var persisted = store().create(job);
    var reloaded = store().findById(persisted.getId()).orElseThrow();
    assertEquals(JobStatus.PENDING, reloaded.getStatus());
    assertEquals(schedule, reloaded.getScheduledTime());
  }

  private static void assertCutoffs(
      String label, ToLongFunction<Instant> actual, boolean inclusive) {
    assertAll(
        label,
        Arrays.stream(OFFSETS)
            .mapToObj(
                offset ->
                    () -> {
                      Instant cutoff = FIRST.plusNanos(offset);
                      long expected =
                          Stream.of(FIRST, SECOND)
                              .filter(
                                  time ->
                                      time.isBefore(cutoff) || (inclusive && time.equals(cutoff)))
                              .count();
                      assertEquals(
                          expected, actual.applyAsLong(cutoff), "cutoff offset " + offset + " ns");
                    }));
  }
}
