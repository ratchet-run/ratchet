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

import jakarta.persistence.EntityManager;
import jakarta.persistence.Query;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;

/** Resolves JPA query factories against the persistence API in use. */
public final class JpaQueryFactories {
  // JPA 4 narrows the factory return types. The query methods still use the JPA 3 interfaces.
  private static final MethodHandle NATIVE = factory("createNativeQuery", String.class);
  private static final MethodHandle MAPPED_NATIVE =
      factory("createNativeQuery", String.class, Class.class);
  private static final MethodHandle JPQL = factory("createQuery", String.class);

  private JpaQueryFactories() {}

  static Query createNative(EntityManager em, String sql) {
    return invoke(NATIVE, em, sql);
  }

  static Query createNative(EntityManager em, String sql, Class<?> resultClass) {
    try {
      return (Query) MAPPED_NATIVE.invokeExact(em, sql, resultClass);
    } catch (RuntimeException | Error failure) {
      throw failure;
    } catch (Throwable failure) {
      throw new IllegalStateException("Could not create mapped JPA query", failure);
    }
  }

  /** Creates an untyped JPQL mutation query. */
  public static Query createJpqlMutation(EntityManager em, String jpql) {
    return invoke(JPQL, em, jpql);
  }

  private static Query invoke(MethodHandle factory, EntityManager em, String text) {
    try {
      return (Query) factory.invokeExact(em, text);
    } catch (RuntimeException | Error failure) {
      throw failure;
    } catch (Throwable failure) {
      throw new IllegalStateException("Could not create JPA query", failure);
    }
  }

  private static MethodHandle factory(String name, Class<?>... parameters) {
    try {
      var method = EntityManager.class.getMethod(name, parameters);
      var signature = MethodType.methodType(Query.class, EntityManager.class);
      return MethodHandles.publicLookup()
          .unreflect(method)
          .asType(signature.appendParameterTypes(parameters));
    } catch (ReflectiveOperationException failure) {
      throw new ExceptionInInitializerError(failure);
    }
  }
}
