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
import jakarta.persistence.FlushModeType;
import jakarta.persistence.Query;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.List;
import java.util.Set;

final class HibernateReturningMutation {
  private static final ClassValue<Access> ACCESS =
      new ClassValue<>() {
        @Override
        protected Access computeValue(Class<?> metamodelType) {
          try {
            return new Access(metamodelType.getClassLoader());
          } catch (ReflectiveOperationException | LinkageError | SecurityException unavailable) {
            throw new IllegalStateException(
                "Hibernate returning mutation cleanup is unavailable", unavailable);
          }
        }
      };

  private HibernateReturningMutation() {}

  static void prepare(
      EntityManager em,
      Query query,
      Class<?> metamodelType,
      List<String> flushSpaces,
      Set<String> writeSpaces,
      Set<String> directCollectionRoles) {
    Access access = ACCESS.get(metamodelType);
    Object session = em.unwrap(access.sessionType);
    if (session == null
        || !em.isJoinedToTransaction()
        || !(boolean) invoke(access.eventSource, session)
        || !(boolean) invoke(access.active, session)) {
      throw new IllegalStateException(
          "Hibernate returning mutation cleanup requires a joined stateful session");
    }
    // Same order as Hibernate's native executeUpdate, with separate read and write dependencies.
    try {
      invoke(access.autoFlush, session, Set.copyOf(flushSpaces));
    } catch (RuntimeException failure) {
      // Native select execution converts provider exceptions and applies its JPA rollback rules.
      if (!access.hibernateException.isInstance(failure)) throw failure;
      Object converter = invoke(access.exceptionConverter, session);
      throw (RuntimeException) invoke(access.convert, converter, failure, access.noLocks);
    }
    invoke(access.schedule, null, session, writeSpaces);
    if (!directCollectionRoles.isEmpty()) {
      HibernateReturningCollectionCleanup.enlist(
          em, session, access.sessionType, directCollectionRoles);
    }
    // The one-use SELECT plan should not autoflush again after the mutation action is registered.
    query.setFlushMode(FlushModeType.COMMIT);
  }

  static Object invoke(Method method, Object target, Object... args) {
    try {
      return method.invoke(target, args);
    } catch (InvocationTargetException failure) {
      Throwable cause = failure.getCause();
      if (cause instanceof RuntimeException runtime) throw runtime;
      if (cause instanceof Error error) throw error;
      throw new IllegalStateException("Hibernate returning mutation preparation failed", cause);
    } catch (ReflectiveOperationException failure) {
      throw new IllegalStateException(
          "Hibernate returning mutation cleanup is inaccessible", failure);
    }
  }

  private static final class Access {
    private final Class<?> sessionType;
    private final Method eventSource;
    private final Method active;
    private final Method autoFlush;
    private final Class<?> hibernateException;
    private final Method exceptionConverter;
    private final Method convert;
    private final Object noLocks;
    private final Method schedule;

    Access(ClassLoader loader) throws ReflectiveOperationException {
      sessionType =
          Class.forName("org.hibernate.engine.spi.SharedSessionContractImplementor", false, loader);
      eventSource = sessionType.getMethod("isEventSource");
      active = sessionType.getMethod("isTransactionInProgress");
      autoFlush = sessionType.getMethod("autoFlushIfRequired", Set.class);
      hibernateException = Class.forName("org.hibernate.HibernateException", false, loader);
      exceptionConverter = sessionType.getMethod("getExceptionConverter");
      Class<?> lockOptions = Class.forName("org.hibernate.LockOptions", false, loader);
      convert =
          exceptionConverter.getReturnType().getMethod("convert", hibernateException, lockOptions);
      noLocks = lockOptions.getField("NONE").get(null);
      // Hibernate has no JPA or public provider API to enlist the bulk cleanup for a result query.
      Class<?> type =
          Class.forName("org.hibernate.action.internal.BulkOperationCleanupAction", false, loader);
      schedule = type.getMethod("schedule", sessionType, Set.class);
    }
  }
}
