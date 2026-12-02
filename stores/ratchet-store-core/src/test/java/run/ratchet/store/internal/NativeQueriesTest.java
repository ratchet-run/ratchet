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
package run.ratchet.store.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_MOCKS;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import jakarta.persistence.EntityManager;
import jakarta.persistence.Query;
import jakarta.persistence.metamodel.Metamodel;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import run.ratchet.store.entity.ArchivedJobEntity;
import run.ratchet.store.entity.BatchEntity;
import run.ratchet.store.entity.BatchMetricsEntity;
import run.ratchet.store.entity.JobEntity;
import run.ratchet.store.entity.JobExecutionEntity;
import run.ratchet.store.entity.JobLogEntity;
import run.ratchet.store.entity.NodeEntity;
import run.ratchet.store.entity.ResourceLimitEntity;
import run.ratchet.store.entity.ResourcePermitEntity;
import run.ratchet.store.entity.WorkflowConditionEntity;

class NativeQueriesTest {
  private static final String SQL = "SELECT * FROM scheduler_node";
  private static final List<Object> ALL_SPACES =
      List.of(
          ArchivedJobEntity.class,
          BatchEntity.class,
          BatchMetricsEntity.class,
          JobEntity.class,
          JobExecutionEntity.class,
          JobLogEntity.class,
          NodeEntity.class,
          ResourceLimitEntity.class,
          ResourcePermitEntity.class,
          WorkflowConditionEntity.class,
          "ratchet_upgrade_check",
          "scheduler_business_key_reservation",
          "scheduler_event_outbox",
          "scheduler_idempotency_key",
          "scheduler_job_extension_state",
          "scheduler_job_properties",
          "scheduler_job_queue",
          "scheduler_job_tag",
          "scheduler_lock",
          "scheduler_partition",
          "scheduler_partition_set",
          "scheduler_recurring_job",
          "scheduler_recurring_job_archive",
          "scheduler_resource_waiter");

  private final EntityManager em = mock(EntityManager.class);
  private final Query query = mock(Query.class);
  private final Metamodel metamodel = mock(Metamodel.class, RETURNS_MOCKS);

  @Test
  void synchronizesNativeQuery() {
    when(em.createNativeQuery(SQL)).thenReturn(query);

    assertSame(query, NativeQueries.create(em, SQL));

    verify(em).createNativeQuery(SQL);
    assertSpaces(ALL_SPACES);
  }

  @Test
  void synchronizesNativeQueryWithResultClass() {
    when(em.createNativeQuery(SQL, NodeEntity.class)).thenReturn(query);

    assertSame(query, NativeQueries.create(em, SQL, NodeEntity.class));

    verify(em).createNativeQuery(SQL, NodeEntity.class);
    assertSpaces(ALL_SPACES);
  }

  @Test
  void skipsRatchetEntityClassesUnmappedInThisPersistenceUnit() {
    when(em.createNativeQuery(SQL)).thenReturn(query);
    doThrow(IllegalArgumentException.class).when(metamodel).entity(ArchivedJobEntity.class);

    assertSame(query, NativeQueries.create(em, SQL));

    verify(em).createNativeQuery(SQL);
    var expected = new ArrayList<>(ALL_SPACES);
    expected.remove(ArchivedJobEntity.class);
    assertSpaces(expected);
  }

  private void assertSpaces(List<Object> expected) {
    ArgumentCaptor<Object> hint = ArgumentCaptor.forClass(Object.class);
    verify(query).setHint(eq("org.hibernate.query.native.spaces"), hint.capture());
    verifyNoMoreInteractions(em, query);

    when(em.getMetamodel()).thenReturn(metamodel);
    List<Object> actual = new ArrayList<>();
    for (Object space : assertInstanceOf(Iterable.class, hint.getValue())) {
      actual.add(space);
    }
    assertEquals(expected, actual);
    verify(em).getMetamodel();
    verifyNoMoreInteractions(em, query);
  }
}
