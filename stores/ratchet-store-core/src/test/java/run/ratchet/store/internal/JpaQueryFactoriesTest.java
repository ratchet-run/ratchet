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
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import jakarta.persistence.EntityManager;
import jakarta.persistence.PersistenceException;
import jakarta.persistence.Query;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class JpaQueryFactoriesTest {

  @Test
  void adaptsBothNativeOverloadsAndUntypedJpqlOnTheActiveJpaApi() {
    List<String> calls = new ArrayList<>();
    List<Query> returned = new ArrayList<>();
    var em =
        entityManager(
            (proxy, method, args) -> {
              calls.add(method.getName() + List.of(args));
              var projection = method.getReturnType();
              var query =
                  (Query)
                      Proxy.newProxyInstance(
                          projection.getClassLoader(),
                          new Class<?>[] {projection},
                          (queryProxy, queryMethod, queryArgs) -> {
                            calls.add(queryMethod.getName() + ":" + queryArgs[0]);
                            return queryProxy;
                          });
              returned.add(query);
              return query;
            });

    assertSame(NativeQueries.create(em, "SELECT a"), returned.get(0));
    assertSame(NativeQueries.create(em, "SELECT b", String.class), returned.get(1));
    assertSame(JpaQueryFactories.createNative(em, "SELECT c"), returned.get(2));
    assertSame(JpaQueryFactories.createJpqlMutation(em, "DELETE FROM Example"), returned.get(3));
    assertEquals(
        List.of(
            "createNativeQuery[SELECT a]",
            "setHint:org.hibernate.query.native.spaces",
            "createNativeQuery[SELECT b, class java.lang.String]",
            "setHint:org.hibernate.query.native.spaces",
            "createNativeQuery[SELECT c]",
            "createQuery[DELETE FROM Example]"),
        calls);
  }

  @Test
  void keepsProviderExceptionsAndErrorsUnwrapped() {
    var failure = new PersistenceException("factory rejected SQL");
    var em =
        entityManager(
            (proxy, method, args) -> {
              throw failure;
            });
    assertSame(
        failure,
        assertThrows(PersistenceException.class, () -> NativeQueries.create(em, "SELECT a")));

    var error = new LinkageError("provider failure");
    var failing =
        entityManager(
            (proxy, method, args) -> {
              throw error;
            });
    assertSame(
        error,
        assertThrows(
            LinkageError.class, () -> NativeQueries.create(failing, "SELECT b", String.class)));
  }

  private static EntityManager entityManager(InvocationHandler handler) {
    return (EntityManager)
        Proxy.newProxyInstance(
            EntityManager.class.getClassLoader(), new Class<?>[] {EntityManager.class}, handler);
  }
}
