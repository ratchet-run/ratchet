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
package run.ratchet.store.sqlserver;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.hibernate.Session;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import run.ratchet.api.BackoffPolicy;
import run.ratchet.api.JobFilter;
import run.ratchet.api.RecurringMisfirePolicy;
import run.ratchet.api.RecurringOverlapPolicy;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobPayload;
import run.ratchet.store.spi.JobPropertyStore;
import run.ratchet.store.spi.JobQueryStore;
import run.ratchet.store.spi.RecurringJobDefinition;
import run.ratchet.store.spi.RecurringJobStore;
import run.ratchet.store.sqlserver.converter.UuidByteArrayConverter;

class SqlserverUnicodePropertyBindModeTest {
  private static final String WRITE_KEY = "ext.write";
  private static final String FILTER_KEY = "ext.query";
  private static final String RECURRING_FILTER_KEY = "ext.recurring";
  private static final String VALUE = "漢😀界";
  private static final String OTHER = "漢😀異";

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void propertyValuesKeepUnicodeInEitherJdbcStringMode(boolean defaultUnicode) {
    var defaultFixture = new BindModeFixture();
    var fixture = defaultUnicode ? defaultFixture : new NonUnicodeBindModeFixture();
    defaultFixture.cleanupStore();
    try {
      fixture.assertBindingMode(defaultUnicode);
      var defaultStore = defaultFixture.store();
      var properties = fixture.store().capability(JobPropertyStore.class).orElseThrow();
      var referenceProperties = defaultStore.capability(JobPropertyStore.class).orElseThrow();
      var query = fixture.store().capability(JobQueryStore.class).orElseThrow();
      var recurring = fixture.store().capability(RecurringJobStore.class).orElseThrow();
      var referenceRecurring = defaultStore.capability(RecurringJobStore.class).orElseThrow();
      var job = defaultStore.create(defaultFixture.newPendingJob());
      var distractor = defaultStore.create(defaultFixture.newPendingJob());
      var master = recurringDefinition(UUID.randomUUID());
      var otherMaster = recurringDefinition(UUID.randomUUID());
      referenceRecurring.createRecurring(master, List.of());
      referenceRecurring.createRecurring(otherMaster, List.of());
      // Properties reference scheduler_job, so both recurring IDs also need cold rows.
      var recurringPropertyOwner = defaultFixture.newPendingJob();
      recurringPropertyOwner.setId(master.id());
      defaultStore.create(recurringPropertyOwner);
      var otherPropertyOwner = defaultFixture.newPendingJob();
      otherPropertyOwner.setId(otherMaster.id());
      defaultStore.create(otherPropertyOwner);

      // Seed filters through the default connection so a lossy write cannot mask a lossy filter.
      referenceProperties.putProperty(job.getId(), FILTER_KEY, VALUE);
      referenceProperties.putProperty(distractor.getId(), FILTER_KEY, OTHER);
      referenceProperties.putProperty(master.id(), RECURRING_FILTER_KEY, VALUE);
      referenceProperties.putProperty(otherMaster.id(), RECURRING_FILTER_KEY, OTHER);
      assertEquals(VALUE, referenceProperties.getProperty(job.getId(), FILTER_KEY).orElseThrow());
      assertEquals(
          VALUE, referenceProperties.getProperty(master.id(), RECURRING_FILTER_KEY).orElseThrow());

      var prefix = "漢".repeat(511) + "😀";
      var exact = prefix + "界".repeat(511);
      var samePrefix = prefix + "異".repeat(511);
      var observedCounts = new ArrayList<Long>();
      fixture.observeNativeQueries(
          (sql, event) -> {
            if (!event.completed()
                && (sql.contains("MERGE scheduler_job_properties")
                    || sql.contains("wanted(value)"))) {
              observedCounts.add(sql.chars().filter(character -> character == '?').count());
            }
          });
      properties.putProperty(job.getId(), WRITE_KEY, VALUE);
      var inserted = referenceProperties.getProperty(job.getId(), WRITE_KEY).orElseThrow();
      properties.putProperty(job.getId(), WRITE_KEY, OTHER);
      var updated = properties.getProperty(job.getId(), WRITE_KEY).orElseThrow();
      properties.putProperty(job.getId(), "ext.empty", "");
      assertEquals(Optional.of(""), properties.getProperty(job.getId(), "ext.empty"));
      properties.putProperty(job.getId(), "ext.null", null);
      assertTrue(properties.getProperty(job.getId(), "ext.null").isEmpty());
      fixture.assertStoredNull(job.getId(), "ext.null");
      fixture.observeNativeQueries((sql, event) -> {});

      properties.putProperty(job.getId(), FILTER_KEY, exact);
      properties.putProperty(distractor.getId(), FILTER_KEY, samePrefix);
      properties.putProperty(master.id(), RECURRING_FILTER_KEY, exact);
      properties.putProperty(otherMaster.id(), RECURRING_FILTER_KEY, samePrefix);
      assertEquals(exact, referenceProperties.getProperty(job.getId(), FILTER_KEY).orElseThrow());
      assertEquals(
          exact, referenceProperties.getProperty(master.id(), RECURRING_FILTER_KEY).orElseThrow());

      fixture.observeNativeQueries(
          (sql, event) -> {
            if (!event.completed() && sql.contains("wanted(value)")) {
              observedCounts.add(sql.chars().filter(character -> character == '?').count());
            }
          });
      JobFilter filter =
          JobFilter.builder().propertyIn(FILTER_KEY, List.of(exact, "absent")).build();
      JobFilter recurringFilter =
          JobFilter.builder().propertyEquals(RECURRING_FILTER_KEY, exact).build();
      assertAll(
          () -> assertEquals(VALUE, inserted, "insert through configured connection"),
          () -> assertEquals(OTHER, updated, "update/read"),
          () -> assertEquals(1, query.countJobs(filter), "job count"),
          () ->
              assertEquals(
                  List.of(job.getId()),
                  query.searchJobs(filter, 5, 0).stream().map(JobEntity::getId).toList(),
                  "job filter"),
          () -> assertEquals(1, recurring.countRecurring(recurringFilter), "recurring count"),
          () ->
              assertEquals(
                  List.of(master.id()),
                  recurring.searchRecurring(recurringFilter, 5, 0).stream()
                      .map(RecurringJobDefinition::id)
                      .toList(),
                  "recurring filter"),
          () ->
              assertEquals(
                  0,
                  query.countJobs(
                      filter.toBuilder().propertyEquals(FILTER_KEY, exact + "x").build()),
                  "overlong job filter"),
          () ->
              assertEquals(
                  0,
                  recurring.countRecurring(
                      recurringFilter.toBuilder()
                          .propertyEquals(RECURRING_FILTER_KEY, exact + "x")
                          .build()),
                  "overlong recurring filter"));
      assertEquals(
          List.of(3L, 3L, 3L, 3L, 3L, 3L, 2L, 2L, 2L, 2L),
          observedCounts,
          "one parameter per property value plus the existing key");

    } finally {
      fixture.observeNativeQueries((sql, event) -> {});
      defaultFixture.cleanupStore();
    }
  }

  private static RecurringJobDefinition recurringDefinition(UUID id) {
    var payload =
        new JobPayload("run.ratchet.tck.store.NoopTask", "run", "()V", true, List.of(), null);
    var now = Instant.parse("2027-01-01T00:00:00Z");
    return new RecurringJobDefinition(
        id,
        "0 * * * * ?",
        "UTC",
        now,
        false,
        null,
        2,
        0,
        BackoffPolicy.NONE,
        0,
        0,
        payload,
        null,
        null,
        null,
        null,
        null,
        now,
        null,
        false,
        RecurringMisfirePolicy.defaults(),
        RecurringOverlapPolicy.ALLOW);
  }

  private static class BindModeFixture extends SqlserverTestFixture {
    void assertStoredNull(UUID id, String key) {
      runInTransaction(
          () ->
              currentEntityManager()
                  .unwrap(Session.class)
                  .doWork(
                      connection -> {
                        try (var statement =
                            connection.prepareStatement(
                                """
                                    SELECT COUNT(*) FROM scheduler_job_properties
                                    WHERE job_id = ? AND property_key = ? AND value IS NULL
                                    """)) {
                          statement.setBytes(1, UuidByteArrayConverter.toBytes(id));
                          statement.setString(2, key);
                          try (var rows = statement.executeQuery()) {
                            assertTrue(rows.next());
                            assertEquals(1, rows.getInt(1));
                          }
                        }
                      }));
    }

    void assertBindingMode(boolean expectedUnicode) {
      runInTransaction(
          () ->
              currentEntityManager()
                  .unwrap(Session.class)
                  .doWork(
                      connection -> {
                        try (var statement =
                            connection.prepareStatement(
                                """
                                    SELECT SQL_VARIANT_PROPERTY(?, 'BaseType'),
                                           COLLATIONPROPERTY(CAST(DATABASEPROPERTYEX(
                                             DB_NAME(), 'Collation') AS NVARCHAR(128)), 'CodePage')
                                    """)) {
                          statement.setString(1, "mode-control");
                          try (var rows = statement.executeQuery()) {
                            assertTrue(rows.next());
                            assertEquals(
                                expectedUnicode ? "nvarchar" : "varchar", rows.getString(1));
                            assertNotEquals(65001, rows.getInt(2));
                          }
                        }
                      }));
    }
  }

  private static final class NonUnicodeBindModeFixture extends BindModeFixture {
    @Override
    protected String persistenceUnitName() {
      return "ratchet-sqlserver-nonunicode-bind-tck";
    }

    @Override
    protected Map<String, Object> jpaProperties() {
      var overrides = new HashMap<>(super.jpaProperties());
      overrides.put(
          "jakarta.persistence.jdbc.url",
          container().getJdbcUrl() + ";sendStringParametersAsUnicode=false");
      return overrides;
    }
  }
}
