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

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import jakarta.persistence.EntityManager;
import jakarta.persistence.Query;
import jakarta.persistence.metamodel.Metamodel;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import run.ratchet.store.entity.NodeEntity;

class NativeQueriesTest {
  private static final String SQL = "SELECT * FROM scheduler_node";
  private final EntityManager em = mock(EntityManager.class);
  private final Query query = mock(Query.class);

  @Test
  void defersMetadataLookupUntilTheProviderConsumesTheHint() {
    when(em.createNativeQuery(SQL)).thenReturn(query);

    assertSame(query, NativeQueries.create(em, SQL));

    verify(em).createNativeQuery(SQL);
    captureHint();
    verifyNoMoreInteractions(em, query);
  }

  @Test
  void mappedResultQueryAlsoDefersMetadataLookup() {
    when(em.createNativeQuery(SQL, NodeEntity.class)).thenReturn(query);

    assertSame(query, NativeQueries.create(em, SQL, NodeEntity.class));

    verify(em).createNativeQuery(SQL, NodeEntity.class);
    captureHint();
    verifyNoMoreInteractions(em, query);
  }

  @Test
  void retainsProviderDefaultsWhenHibernateMetadataCannotBeResolved() {
    when(em.createNativeQuery(SQL)).thenReturn(query);
    when(em.getMetamodel()).thenReturn(mock(Metamodel.class));

    assertSame(query, NativeQueries.create(em, SQL));

    // No resolved spaces means Hibernate keeps its conservative flush and cleanup.
    assertFalse(captureHint().iterator().hasNext());
    verify(em).getMetamodel();
  }

  private Iterable<?> captureHint() {
    ArgumentCaptor<Object> hint = ArgumentCaptor.forClass(Object.class);
    verify(query).setHint(eq("org.hibernate.query.native.spaces"), hint.capture());
    return assertInstanceOf(Iterable.class, hint.getValue());
  }
}
