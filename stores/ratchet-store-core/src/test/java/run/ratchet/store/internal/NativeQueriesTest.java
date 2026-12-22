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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import jakarta.persistence.EntityManager;
import jakarta.persistence.Query;
import jakarta.persistence.metamodel.Metamodel;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import run.ratchet.store.entity.NodeEntity;

class NativeQueriesTest {
  private static final String SQL = "SELECT * FROM scheduler_node";
  private final EntityManager em = mock(EntityManager.class);
  private final Query query = mock(Query.class);

  @AfterEach
  void clearPrefix() {
    NativeQueries.prefixStatements(em, "");
  }

  @Test
  void prefixesOnlyTheRegisteredManager() {
    NativeQueries.prefixStatements(em, "hint ");
    assertStatement(em, "hint " + SQL);
    assertStatement(mock(EntityManager.class), SQL);
  }

  @Test
  void distinguishesManagersWithEqualDelegates() {
    List<String> firstSql = new ArrayList<>();
    List<String> secondSql = new ArrayList<>();
    EntityManager first = recordingManager(firstSql, query);
    EntityManager second = recordingManager(secondSql, mock(Query.class));

    try {
      NativeQueries.prefixStatements(first, "a ");
      NativeQueries.create(first, SQL);
      NativeQueries.create(second, SQL);

      assertEquals(List.of("a " + SQL), firstSql);
      assertEquals(List.of(SQL), secondSql);
    } finally {
      NativeQueries.prefixStatements(first, "");
    }
  }

  @Test
  void prefixesAndRemovesManyLiveManagers() {
    List<EntityManager> managers = new ArrayList<>();
    List<String> statements = new ArrayList<>();
    List<Integer> sample = List.of(0, 1, 5000, 9999);
    try {
      for (int i = 0; i < 10_000; i++) {
        EntityManager manager = recordingManager(statements, query);
        managers.add(manager);
        NativeQueries.prefixStatements(manager, i + " ");
      }
      for (int i : sample) {
        NativeQueries.create(managers.get(i), SQL);
        assertEquals(List.of(i + " " + SQL), statements);
        statements.clear();
      }
    } finally {
      for (EntityManager manager : managers) NativeQueries.prefixStatements(manager, "");
    }

    for (int i : sample) {
      NativeQueries.create(managers.get(i), SQL);
      assertEquals(List.of(SQL), statements);
      statements.clear();
    }
  }

  private static EntityManager recordingManager(List<String> statements, Query result) {
    return (EntityManager)
        Proxy.newProxyInstance(
            EntityManager.class.getClassLoader(),
            new Class<?>[] {EntityManager.class},
            (proxy, method, args) ->
                switch (method.getName()) {
                  case "equals" -> true;
                  case "hashCode" -> 7;
                  case "createNativeQuery" -> {
                    statements.add((String) args[0]);
                    yield result;
                  }
                  default -> null;
                });
  }

  @Test
  void prefixesMappedQueries() {
    NativeQueries.prefixStatements(em, "hint ");
    when(em.createNativeQuery("hint " + SQL, NodeEntity.class)).thenReturn(query);

    assertSame(query, NativeQueries.create(em, SQL, NodeEntity.class));

    verify(em).createNativeQuery("hint " + SQL, NodeEntity.class);
    captureHint();
    verifyNoMoreInteractions(em, query);
  }

  @Test
  void replacesThePrefix() {
    NativeQueries.prefixStatements(em, "old ");
    NativeQueries.prefixStatements(em, "new ");
    assertStatement(em, "new " + SQL);
  }

  @Test
  void removesThePrefix() {
    NativeQueries.prefixStatements(em, "hint ");
    NativeQueries.prefixStatements(em, "");
    assertStatement(em, SQL);
  }

  private void assertStatement(EntityManager manager, String expected) {
    Query result = mock(Query.class);
    when(manager.createNativeQuery(expected)).thenReturn(result);
    assertSame(result, NativeQueries.create(manager, SQL));
    verify(manager).createNativeQuery(expected);
    verify(result).setHint(eq("org.hibernate.query.native.spaces"), any(Iterable.class));
    verifyNoMoreInteractions(manager, result);
  }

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
