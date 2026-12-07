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
package run.ratchet.tck.store.sql;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.SQLException;
import java.time.Instant;
import java.util.Calendar;
import java.util.Optional;
import java.util.TimeZone;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import run.ratchet.api.BusinessKeyHolder;
import run.ratchet.api.JobStatus;
import run.ratchet.api.JobType;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.tck.store.JpaContainerFixture;

/** Verifies the expiration sweep against a hold's actual stored timestamp. */
public abstract class AbstractSqlBusinessKeyHoldExpiryTest {
  private static final Instant EXPIRY = Instant.parse("2020-01-02T03:04:05.999999Z");
  private static final String HELD_KEY = "held-expiry-cutoff";
  private static final String PENDING_KEY = "unheld-expiry-control";
  private static final String NODE = "expiry-cutoff-node";

  protected abstract JpaContainerFixture fixture();

  @BeforeEach
  @AfterEach
  void clean() {
    fixture().cleanupStore();
  }

  @ParameterizedTest
  @ValueSource(longs = {-1_000, -1, 0, 1, 49, 50, 100, 499, 500, 999, 1_000})
  void expirySweepUsesStrictlyBeforeCutoff(long offsetNanos) throws SQLException {
    var store = fixture().store();
    var pending = store.create(pendingJob(PENDING_KEY));
    var held = store.create(pendingJob(HELD_KEY));
    assertTrue(store.tryPickUpJob(held.getId(), NODE));
    long claim = store.findById(held.getId()).orElseThrow().getClaimSeq();
    assertTrue(claim > 0);
    assertTrue(store.cancelRunningJob(held.getId(), EXPIRY));

    var original = new Reservation("QUEUE", EXPIRY, NODE, claim);
    var normal = new Reservation("QUEUE", null, null, null);
    var heldOwner = new BusinessKeyHolder(held.getId(), JobType.SINGLE, JobStatus.CANCELED);
    var pendingOwner = new BusinessKeyHolder(pending.getId(), JobType.SINGLE, JobStatus.PENDING);
    assertEquals(Optional.of(original), reservation(HELD_KEY));
    assertEquals(Optional.of(normal), reservation(PENDING_KEY));
    assertEquals(Optional.of(heldOwner), store.findBusinessKeyHolder(HELD_KEY));

    int deleted = store.deleteExpiredBusinessKeyHolds(EXPIRY.plusNanos(offsetNanos), 1);
    boolean expired = offsetNanos > 0;
    assertAll(
        () -> assertEquals(expired ? 1 : 0, deleted),
        () ->
            assertEquals(expired ? Optional.empty() : Optional.of(original), reservation(HELD_KEY)),
        () ->
            assertEquals(
                expired ? Optional.empty() : Optional.of(heldOwner),
                store.findBusinessKeyHolder(HELD_KEY)),
        () -> assertEquals(JobStatus.CANCELED, store.getJobStatus(held.getId())),
        () -> assertEquals(Optional.of(normal), reservation(PENDING_KEY)),
        () -> assertEquals(Optional.of(pendingOwner), store.findBusinessKeyHolder(PENDING_KEY)));
  }

  private JobEntity pendingJob(String key) {
    var job = fixture().newPendingJob();
    job.setBusinessKey(key);
    return job;
  }

  private Optional<Reservation> reservation(String key) throws SQLException {
    try (var connection = fixture().openConnection();
        var query =
            connection.prepareStatement(
                """
                SELECT owner_table, held_until, held_by_node, held_claim_seq
                FROM scheduler_business_key_reservation WHERE business_key = ?
                """)) {
      query.setString(1, key);
      try (var rows = query.executeQuery()) {
        if (!rows.next()) {
          return Optional.empty();
        }
        var expiry = rows.getTimestamp(2, Calendar.getInstance(TimeZone.getTimeZone("UTC")));
        long claim = rows.getLong(4);
        Long sequence = rows.wasNull() ? null : claim;
        var row =
            new Reservation(
                rows.getString(1),
                expiry == null ? null : expiry.toInstant(),
                rows.getString(3),
                sequence);
        assertFalse(rows.next());
        return Optional.of(row);
      }
    }
  }

  private record Reservation(String ownerTable, Instant expiry, String ownerNode, Long claim) {}
}
