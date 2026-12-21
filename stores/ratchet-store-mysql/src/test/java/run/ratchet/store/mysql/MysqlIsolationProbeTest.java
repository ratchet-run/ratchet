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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;

import jakarta.persistence.EntityManager;
import jakarta.persistence.Persistence;
import java.util.HashMap;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import run.ratchet.api.RatchetOptions;
import run.ratchet.spi.MetricsCollector;
import run.ratchet.store.sql.api.SqlJobStore;
import run.ratchet.store.util.IsolationCheckFailedException;

class MysqlIsolationProbeTest {

  private final MysqlTestFixture fixture = new MysqlTestFixture();

  @AfterEach
  void cleanup() {
    fixture.cleanupStore();
  }

  @Test
  void aStoreCreatedInATransactionLeavesItUsable() {
    withEntityManager(
        "4",
        em -> {
          em.getTransaction().begin();
          var id = store(em).create(fixture.newPendingJob()).getId();
          assertFalse(em.getTransaction().getRollbackOnly());
          em.getTransaction().commit();
          assertEquals(id, fixture.store().findById(id).orElseThrow().getId());
        });
  }

  @Test
  void anUnsupportedLevelIsStillRejected() {
    withEntityManager(
        "8", em -> assertThrows(IsolationCheckFailedException.class, () -> store(em)));
  }

  private void withEntityManager(String isolation, Consumer<EntityManager> work) {
    var properties = new HashMap<String, Object>(fixture.jpaProperties());
    properties.put("jakarta.persistence.jdbc.url", MysqlTestFixture.jdbcUrl());
    properties.put("jakarta.persistence.jdbc.user", MysqlTestFixture.username());
    properties.put("jakarta.persistence.jdbc.password", MysqlTestFixture.password());
    properties.put("hibernate.connection.isolation", isolation);
    try (var emf = Persistence.createEntityManagerFactory("ratchet-mysql-tck", properties);
        var em = emf.createEntityManager()) {
      try {
        work.accept(em);
      } finally {
        if (em.getTransaction().isActive()) em.getTransaction().rollback();
      }
    }
  }

  private static SqlJobStore store(EntityManager em) {
    return MysqlJobStoreFactory.create(em, RatchetOptions.defaults(), mock(MetricsCollector.class));
  }
}
