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
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import jakarta.persistence.Persistence;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HashMap;
import java.util.UUID;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import run.ratchet.api.RatchetOptions;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.spi.JobStore;
import run.ratchet.tck.store.AbstractJobRetryStoreContract;

class MysqlJobRetryStoreContractTest extends AbstractJobRetryStoreContract {

  private final MysqlTestFixture fixture = new MysqlTestFixture();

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

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void markMissingTargetFindsAnAlreadyMarkedJob(boolean useAffectedRows) {
    UUID id = persist(newBatchParentJob()).getId();
    Instant first = store().getDatabaseTime().truncatedTo(ChronoUnit.MILLIS);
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
        assertTrue(store.markMissingTarget(id, first));
        assertTrue(store.markMissingTarget(id, first.plusSeconds(60)));
        assertFalse(store.markMissingTarget(UUID.randomUUID(), first));
        tx.commit();
      } finally {
        if (tx.isActive()) {
          tx.rollback();
        }
      }
    }
    assertEquals(first, store().findById(id).orElseThrow().getTargetMissingSince());
  }
}
