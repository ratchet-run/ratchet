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
package run.ratchet.store.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import jakarta.persistence.Persistence;
import java.sql.SQLException;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import run.ratchet.api.JobFilter;
import run.ratchet.api.RatchetOptions;
import run.ratchet.api.RecurringOverlapPolicy;
import run.ratchet.api.exception.RatchetTransientStoreException;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.spi.RecurringExecutionPlan;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.store.spi.RecurringJobStore.ArchiveReason;
import run.ratchet.store.spi.TagStore;
import run.ratchet.tck.store.AbstractRecurringJobStoreContract;
import run.ratchet.tck.store.JobStoreContractFixture;

class MysqlRecurringJobStoreContractTest extends AbstractRecurringJobStoreContract {

  private final MysqlTestFixture fixture = new MysqlTestFixture();

  @Test
  void schedulerCancellationFindsLegacyTagsWithoutChangingExactStoreMatching() {
    UUID legacy = UUID.randomUUID();
    UUID canonical = UUID.randomUUID();
    UUID unrelated = UUID.randomUUID();
    Instant future = Instant.now().plusSeconds(60);
    for (UUID id : List.of(legacy, canonical, unrelated)) {
      recurringStore().createRecurring(definition(id, "0 * * * * ?", future), List.of());
    }
    tagStore().insertTags(legacy, List.of(" İŞ ", "İŞ"));
    tagStore().insertTags(canonical, List.of("i\u0307ş"));
    tagStore().insertTags(unrelated, List.of("iş"));

    assertEquals(0, recurringStore().cancelRecurringJobsByTag("İş"));
    assertEquals(
        2,
        recurringStore()
            .cancelRecurringJobsByApplicationTag(
                "i\u0307ş", tag -> tag.trim().toLowerCase(Locale.ROOT)));
    assertTrue(recurringStore().findArchivedRecurring(legacy).isPresent());
    assertTrue(recurringStore().findArchivedRecurring(canonical).isPresent());
    assertTrue(recurringStore().getRecurring(unrelated).isPresent());
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void identicalUpdateStillReplacesTheTags(boolean useAffectedRows) {
    UUID id = UUID.randomUUID();
    var master = definition(id, "0 * * * * ?", Instant.parse("2027-01-01T00:00:00Z"));
    recurringStore().createRecurring(master, List.of("old"));
    var props = new HashMap<String, Object>(fixture.jpaProperties());
    props.put(
        "jakarta.persistence.jdbc.url",
        MysqlTestFixture.jdbcUrl() + "&useAffectedRows=" + useAffectedRows);
    props.put("jakarta.persistence.jdbc.user", MysqlTestFixture.username());
    props.put("jakarta.persistence.jdbc.password", MysqlTestFixture.password());
    try (var emf = Persistence.createEntityManagerFactory("ratchet-mysql-tck", props);
        var em = emf.createEntityManager()) {
      var store =
          MysqlJobStoreFactory.create(em, RatchetOptions.defaults(), mock(MetricsCollector.class));
      var tx = em.getTransaction();
      tx.begin();
      try {
        assertTrue(store.updateRecurring(id, master, List.of("billing")));
        assertTrue(
            store.updateRecurringPreservingExecutionTarget(
                id, master, List.of("billing", "reports")));
        assertFalse(store.updateRecurring(UUID.randomUUID(), master, List.of()));
        tx.commit();
      } finally {
        if (tx.isActive()) {
          tx.rollback();
        }
      }
    }
    for (String tag : List.of("billing", "reports")) {
      assertEquals(1, recurringStore().countRecurring(JobFilter.builder().tags(tag).build()));
    }
    assertEquals(0, recurringStore().countRecurring(JobFilter.builder().tags("old").build()));
  }

  @Test
  void rejectedArchiveKeepsTheMasterLive() throws SQLException {
    var id = UUID.randomUUID();
    recurringStore()
        .createRecurring(definition(id, "0 * * * * ?", Instant.now().plusSeconds(60)), List.of());
    try (var connection = fixture.openConnection();
        var stmt = connection.createStatement()) {
      stmt.execute(
          "ALTER TABLE scheduler_recurring_job_archive ADD CONSTRAINT reject_canceled "
              + "CHECK (archive_reason <> 'CANCELED')");
      try {
        assertArchiveRejected(id, MysqlTestFixture.MARIADB ? 4025 : 3819);
      } finally {
        stmt.execute("ALTER TABLE scheduler_recurring_job_archive DROP CONSTRAINT reject_canceled");
      }
    }
    assertTrue(recurringStore().cancelRecurringAndArchive(id, ArchiveReason.CANCELED));
    assertTrue(recurringStore().findArchivedRecurring(id).isPresent());
  }

  @Test
  void uniqueConflictWithAnotherArchiveKeepsTheMasterLive() throws SQLException {
    var first = UUID.randomUUID();
    var second = UUID.randomUUID();
    var fire = Instant.now().plusSeconds(60);
    recurringStore().createRecurring(definition(first, "0 * * * * ?", fire), List.of());
    recurringStore().createRecurring(definition(second, "0 * * * * ?", fire), List.of());
    assertTrue(recurringStore().cancelRecurringAndArchive(first, ArchiveReason.CANCELED));
    try (var connection = fixture.openConnection();
        var stmt = connection.createStatement()) {
      stmt.execute(
          "CREATE UNIQUE INDEX one_archive_per_zone ON scheduler_recurring_job_archive (zone_id)");
      try {
        assertArchiveRejected(second, 1062);
        assertTrue(recurringStore().findArchivedRecurring(first).isPresent());
      } finally {
        stmt.execute("DROP INDEX one_archive_per_zone ON scheduler_recurring_job_archive");
      }
    }
  }

  private void assertArchiveRejected(UUID id, int errorCode) {
    Throwable cause =
        assertThrows(
            RuntimeException.class,
            () -> recurringStore().cancelRecurringAndArchive(id, ArchiveReason.CANCELED));
    while (cause.getCause() != null) cause = cause.getCause();
    assertEquals(errorCode, assertInstanceOf(SQLException.class, cause).getErrorCode());
    assertTrue(recurringStore().getRecurring(id).isPresent());
    assertTrue(recurringStore().findArchivedRecurring(id).isEmpty());
  }

  @Test
  void existingArchiveOfTheSameMasterIsPreserved() {
    var id = UUID.randomUUID();
    var fire = Instant.now().plusSeconds(60);
    recurringStore().createRecurring(definition(id, "0 * * * * ?", fire), List.of());
    assertTrue(recurringStore().cancelRecurringAndArchive(id, ArchiveReason.EXHAUSTED));
    var first = recurringStore().findArchivedRecurring(id).orElseThrow();

    recurringStore().createRecurring(definition(id, "0 0 * * * ?", fire), List.of());
    assertTrue(recurringStore().cancelRecurringAndArchive(id, ArchiveReason.CANCELED));
    assertTrue(recurringStore().getRecurring(id).isEmpty());
    assertEquals(first, recurringStore().findArchivedRecurring(id).orElseThrow());
  }

  @Test
  void onlyAHeldBusinessKeyIsReportedAsTransient() {
    var id = UUID.randomUUID();
    var fire = Instant.now().plusSeconds(60);
    String key = "held-" + id;
    recurringStore()
        .createRecurring(definitionWithBusinessKey(id, key, "0 * * * * ?", fire), List.of());

    var sameKey = definitionWithBusinessKey(UUID.randomUUID(), key, "0 * * * * ?", fire);
    assertThrows(
        RatchetTransientStoreException.class,
        () -> recurringStore().createRecurring(sameKey, List.of()));

    var sameId = definitionWithBusinessKey(id, "other-" + id, "0 * * * * ?", fire);
    var failure =
        assertThrows(
            RuntimeException.class, () -> recurringStore().createRecurring(sameId, List.of()));
    assertFalse(failure instanceof RatchetTransientStoreException);
  }

  @Override
  protected RecurringJobStore recurringStore() {
    return (RecurringJobStore) fixture.store();
  }

  @Override
  protected JobStoreContractFixture jobFixture() {
    return fixture;
  }

  @Override
  protected TagStore tagStore() {
    return (TagStore) fixture.store();
  }

  @Override
  protected JobPayload noopPayload() {
    return new JobPayload("run.ratchet.tck.store.NoopTask", "run", "()V", true, List.of(), null);
  }

  @Override
  protected void cleanupRecurringStore() {
    fixture.cleanupStore();
  }

  @Override
  protected void commitRecurringPlansWithLaterFailure(List<RecurringExecutionPlan> plans) {
    var second = plans.get(1);
    // SQL inserts children before advancing masters. Make those inserts valid, then fail
    // at the second master's archive statement after the first master's UPDATE completed.
    var validPlans =
        List.of(
            plans.get(0), new RecurringExecutionPlan(second.claim(), List.of(), second.nextFire()));
    fixture.failBeforeRecurringArchiveAfterAdvance(
        () -> recurringStore().commitRecurringExecutions(validPlans));
  }

  @Test
  void supportsSkippingOverlappingRuns() {
    assertTrue(recurringStore().supportsOverlapPolicy(RecurringOverlapPolicy.SKIP));
  }
}
