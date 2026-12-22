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

import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import jakarta.persistence.EntityManager;
import jakarta.persistence.EntityManagerFactory;
import jakarta.persistence.PersistenceUnitUtil;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import run.ratchet.store.entity.NodeEntity;

class ManagedEntitiesTest {
  private final EntityManager em = mock(EntityManager.class);
  private final PersistenceUnitUtil util = mock(PersistenceUnitUtil.class);
  private final NodeEntity reference = new NodeEntity();

  @BeforeEach
  void setUp() {
    var factory = mock(EntityManagerFactory.class);
    when(em.getEntityManagerFactory()).thenReturn(factory);
    when(factory.getPersistenceUnitUtil()).thenReturn(util);
    when(em.getReference(NodeEntity.class, "node")).thenReturn(reference);
  }

  @Test
  void refreshesAndReturnsLoadedInstance() {
    when(util.isLoaded(reference)).thenReturn(true);

    assertSame(reference, ManagedEntities.refreshManaged(em, NodeEntity.class, "node"));
    verify(em).refresh(reference);
    verify(em, never()).detach(reference);
  }

  @Test
  void detachesUnloadedReferenceWithoutRefreshing() {
    when(util.isLoaded(reference)).thenReturn(false);

    assertNull(ManagedEntities.refreshManaged(em, NodeEntity.class, "node"));
    verify(em).detach(reference);
    verify(em, never()).refresh(reference);
  }
}
