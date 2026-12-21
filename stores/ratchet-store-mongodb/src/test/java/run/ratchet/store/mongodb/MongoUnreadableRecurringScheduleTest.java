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
package run.ratchet.store.mongodb;

import static com.mongodb.client.model.Filters.eq;
import static com.mongodb.client.model.Updates.combine;
import static com.mongodb.client.model.Updates.set;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import com.mongodb.client.MongoCollection;
import java.util.Arrays;
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.bson.Document;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import run.ratchet.api.JobFilter;
import run.ratchet.api.JobQuerySortField;
import run.ratchet.api.NodeTagFilter;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.spi.StoredRecurringJob;
import run.ratchet.store.spi.UnreadableRecurringJob;
import run.ratchet.store.util.RecurringScan;
import run.ratchet.store.util.StoredDataFailure;
import run.ratchet.tck.store.AbstractUnreadableRecurringScheduleContract;

class MongoUnreadableRecurringScheduleTest extends AbstractUnreadableRecurringScheduleContract {

  private static final MongoTestFixture fixture = new MongoTestFixture();

  @AfterAll
  static void closeFixture() {
    fixture.close();
  }

  @Override
  public JobStore store() {
    return fixture.store();
  }

  @Override
  public JobEntity newPendingJob() {
    return fixture.newPendingJob();
  }

  @Override
  public JobEntity newBatchParentJob() {
    return fixture.newBatchParentJob();
  }

  @Override
  public void cleanupStore() {
    fixture.cleanupStore();
  }

  @Override
  protected void overwrite(UUID id, String column, String value) {
    var update =
        column.equals("misfire_policy")
            ? combine(set(column, value), set("max_catch_up_executions", 0))
            : set(column, value);
    if (schedules().updateOne(eq("_id", id), update).getMatchedCount() != 1) {
      throw new AssertionError("No document for " + id);
    }
  }

  @Override
  protected void expireLeases() {
    schedules().updateMany(new Document(), set("claim_expires_at", new Date(0)));
  }

  /**
   * The commit copies the tags of a schedule to its jobs, and SQL has no untyped tag column. The
   * claim sets the schedule aside and the list marks it, so both give the same verdict.
   */
  @ParameterizedTest
  @MethodSource
  void aDamagedTagDoesNotRollBackTheOtherSchedules(List<Object> tags) {
    UUID bad = create(null, 4);
    schedules().updateOne(eq("_id", bad), set("tags", tags));
    UUID good = create(null, 2);

    var scan =
        recurringStore()
            .claimRecurringExecutions(20, "n", NodeTagFilter.NONE, Set.of(), null, d -> true);
    assertEquals(List.of(bad), scan.unreadable().stream().map(UnreadableRecurringJob::id).toList());
    JobFilter filter =
        JobFilter.builder().sortField(JobQuerySortField.PRIORITY).sortAscending(true).build();
    var rows = recurringStore().searchStoredRecurring(filter, 10, 0);
    assertEquals(List.of(good, bad), rows.stream().map(row -> row.metadata().id()).toList());
    assertInstanceOf(StoredRecurringJob.Decoded.class, rows.get(0));
    var broken = assertInstanceOf(StoredRecurringJob.Undecodable.class, rows.get(1));
    assertEquals(StoredDataFailure.UNREADABLE, StoredDataFailure.classify(broken.cause()));

    expireLeases();
    assertFiresWithTheRest(good);
  }

  static Stream<List<Object>> aDamagedTagDoesNotRollBackTheOtherSchedules() {
    return Stream.of(List.of("nightly", 17), Arrays.asList("nightly", null));
  }

  @ParameterizedTest
  @ValueSource(strings = {"priority", "business_key", "max_retries", "payload"})
  void aFieldOfTheWrongTypeDoesNotHideAReadableSchedule(String field) {
    UUID bad = create(null, 4);
    schedules().updateOne(eq("_id", bad), set(field, List.of(17)));
    UUID good = create(null, 2);
    var scan =
        recurringStore()
            .claimRecurringExecutions(20, "n", NodeTagFilter.NONE, Set.of(), null, d -> true);
    assertEquals(List.of(bad), scan.unreadable().stream().map(UnreadableRecurringJob::id).toList());
    assertEquals(good, scan.claims().get(0).definition().id());

    var rows = recurringStore().searchStoredRecurring(JobFilter.builder().build(), 10, 0);
    assertEquals(
        Set.of(good, bad),
        rows.stream().map(row -> row.metadata().id()).collect(Collectors.toSet()));
    for (var row : rows) {
      boolean broken = row.metadata().id().equals(bad);
      assertEquals(broken, row instanceof StoredRecurringJob.Undecodable, field);
    }
  }

  /** MongoDB sorts an array by one of its elements, so it would come back on every scan. */
  @ParameterizedTest
  @MethodSource
  void aScanGoesPastSchedulesWhoseOrderIsDamaged(String field, List<Object> value) {
    Set<UUID> bad = new HashSet<>();
    for (int i = 0; i < RecurringScan.MAX_PAGES; i++) {
      UUID id = create(null, 4);
      schedules().updateOne(eq("_id", id), set(field, value));
      bad.add(id);
    }
    UUID good = create(null, 2);

    var first =
        recurringStore()
            .claimRecurringExecutions(1, "n", NodeTagFilter.NONE, Set.of(), null, d -> true);
    assertEquals(List.of(), first.claims());
    assertEquals(
        bad,
        first.unreadable().stream().map(UnreadableRecurringJob::id).collect(Collectors.toSet()));

    var second =
        recurringStore()
            .claimRecurringExecutions(
                1, "n", NodeTagFilter.NONE, Set.of(), first.resumeAfter(), d -> true);
    assertEquals(good, second.claims().get(0).definition().id());
  }

  static Stream<Arguments> aScanGoesPastSchedulesWhoseOrderIsDamaged() {
    return Stream.of(
        Arguments.of("priority", List.of(17)), Arguments.of("next_fire", List.of(new Date(0))));
  }

  private static MongoCollection<Document> schedules() {
    return fixture.database().getCollection("scheduler_recurring_job");
  }
}
