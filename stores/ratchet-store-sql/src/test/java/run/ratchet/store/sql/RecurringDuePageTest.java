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
package run.ratchet.store.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import run.ratchet.store.spi.RecurringScanPosition;
import run.ratchet.store.sql.SqlRecurringJobOperations.DuePage;

/** With more keys than one statement takes, a page is put together from several statements. */
class RecurringDuePageTest {

  private static final Instant FIRE = Instant.parse("2026-05-12T12:00:00Z");

  @Test
  void rowsComeInClaimOrder() {
    var merged =
        DuePage.merge(
            List.of(
                exhausted(row(4, 1, 1), row(2, 0, 2)),
                exhausted(row(4, 0, 3), row(3, 5, 4)),
                exhausted()));

    assertEquals(List.of(3L, 1L, 4L, 2L), ids(merged));
    assertNull(merged.last());
  }

  /** The databases compare the id as bytes. UUID.compareTo treats both halves as signed. */
  @Test
  void equalPriorityAndTimeAreOrderedByTheBytesOfTheId() {
    var low = new UUID(0x7fL << 56, 0x7fL << 56);
    var middle = new UUID(0x7fL << 56, 0x80L << 56);
    var high = new UUID(0x80L << 56, 0);

    var merged =
        DuePage.merge(
            List.of(exhausted(row(2, 0, high)), exhausted(row(2, 0, middle), row(2, 0, low))));

    assertEquals(
        List.of(low, middle, high), merged.rows().stream().map(row -> (UUID) row[0]).toList());
  }

  /** A statement that filled its page may have more rows right after its last one. */
  @Test
  void pageEndsWhereTheFirstUnfinishedStatementEnds() {
    var merged =
        DuePage.merge(
            List.of(
                unfinished(position(3, 0, 12), row(4, 0, 10), row(3, 0, 12)),
                unfinished(position(1, 0, 21), row(4, 0, 20), row(1, 0, 21)),
                exhausted(row(3, 1, 30))));

    assertEquals(List.of(10L, 20L, 12L), ids(merged));
    assertEquals(position(3, 0, 12), merged.last());
  }

  /** Other nodes can hold every row of one statement. Its place still counts. */
  @Test
  void lockedPageStillMovesTheScanOn() {
    var merged =
        DuePage.merge(
            List.of(unfinished(position(3, 0, 5)), exhausted(row(4, 0, 1), row(2, 0, 2))));

    assertEquals(List.of(1L), ids(merged));
    assertEquals(position(3, 0, 5), merged.last());
  }

  private static DuePage exhausted(Object[]... rows) {
    return new DuePage(Arrays.asList(rows), null);
  }

  private static DuePage unfinished(RecurringScanPosition last, Object[]... rows) {
    return new DuePage(Arrays.asList(rows), last);
  }

  private static RecurringScanPosition position(int priority, int seconds, long id) {
    return new RecurringScanPosition(priority, FIRE.plusSeconds(seconds), new UUID(0, id));
  }

  private static Object[] row(int priority, int seconds, long id) {
    return row(priority, seconds, new UUID(0, id));
  }

  private static Object[] row(int priority, int seconds, UUID id) {
    Object[] row = new Object[22];
    row[0] = id;
    row[1] = priority;
    row[8] = Timestamp.from(FIRE.plusSeconds(seconds));
    return row;
  }

  private static List<Long> ids(DuePage page) {
    return page.rows().stream().map(row -> ((UUID) row[0]).getLeastSignificantBits()).toList();
  }
}
