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
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;

/** Completes the bulk action for collection regions with no affected entity participant. */
final class HibernateReturningCollectionCleanup {
  private static final ClassValue<Access> ACCESS =
      new ClassValue<>() {
        @Override
        protected Access computeValue(Class<?> sessionType) {
          try {
            return new Access(sessionType);
          } catch (ReflectiveOperationException | LinkageError | SecurityException unavailable) {
            throw new IllegalStateException(
                "Hibernate returning collection cleanup is unavailable", unavailable);
          }
        }
      };

  private HibernateReturningCollectionCleanup() {}

  static void enlist(EntityManager em, Object session, Class<?> sessionType, Set<String> roles) {
    var access = ACCESS.get(sessionType);
    List<Object> cacheAccesses;
    try {
      cacheAccesses = NativeQueries.collectionCacheAccess(em, sessionType.getClassLoader(), roles);
    } catch (ReflectiveOperationException | LinkageError | SecurityException unavailable) {
      throw new IllegalStateException(
          "Hibernate returning collection cache access is unavailable", unavailable);
    }
    List<RegionLock> locks = new ArrayList<>();
    // Register first so transaction completion releases even a partially acquired set.
    access.completion().register(session, () -> release(access, locks));
    Set<Object> seenRegions = Collections.newSetFromMap(new IdentityHashMap<>());
    for (Object cache : cacheAccesses) {
      Object region = invoke(access.region(), cache);
      if (seenRegions.add(region)) {
        Object token = invoke(access.lock(), cache);
        locks.add(new RegionLock(cache, token));
        invoke(access.removeAll(), cache, session);
      }
    }
  }

  private static void release(Access access, List<RegionLock> locks) {
    RuntimeException error = null;
    for (RegionLock lock : locks) {
      try {
        invoke(access.unlock(), lock.cache(), lock.token());
      } catch (RuntimeException failure) {
        if (error == null) error = failure;
        else error.addSuppressed(failure);
      }
    }
    if (error != null) throw error;
  }

  private static Object invoke(Method method, Object target, Object... args) {
    return HibernateReturningMutation.invoke(method, target, args);
  }

  private record RegionLock(Object cache, Object token) {}

  private record Access(
      Completion completion, Method region, Method lock, Method removeAll, Method unlock) {
    Access(Class<?> sessionType) throws ReflectiveOperationException {
      this(
          HibernateReturningCollectionCleanup.completion(sessionType),
          cacheType(sessionType),
          sessionType);
    }

    private Access(Completion completion, Class<?> cacheType, Class<?> sessionType)
        throws ReflectiveOperationException {
      this(
          completion,
          cacheType.getMethod("getRegion"),
          cacheType.getMethod("lockRegion"),
          cacheType.getMethod("removeAll", sessionType),
          cacheType.getMethod(
              "unlockRegion",
              Class.forName(
                  "org.hibernate.cache.spi.access.SoftLock", false, sessionType.getClassLoader())));
    }

    private static Class<?> cacheType(Class<?> sessionType) throws ClassNotFoundException {
      return Class.forName(
          "org.hibernate.cache.spi.access.CachedDomainDataAccess",
          false,
          sessionType.getClassLoader());
    }
  }

  private static Completion completion(Class<?> sessionType) throws ReflectiveOperationException {
    ClassLoader loader = sessionType.getClassLoader();
    try {
      Method receiver = sessionType.getMethod("getTransactionCompletionCallbacks");
      Class<?> callbacks =
          Class.forName("org.hibernate.engine.spi.TransactionCompletionCallbacks", false, loader);
      Class<?> callback =
          Class.forName(
              "org.hibernate.engine.spi.TransactionCompletionCallbacks$AfterCompletionCallback",
              false,
              loader);
      return new Completion(
          receiver, null, callbacks.getMethod("registerCallback", callback), callback);
    } catch (NoSuchMethodException hibernate6) {
      Method receiver = sessionType.getMethod("asEventSource");
      Class<?> eventSource = Class.forName("org.hibernate.event.spi.EventSource", false, loader);
      Method queue = eventSource.getMethod("getActionQueue");
      Class<?> callback =
          Class.forName(
              "org.hibernate.action.spi.AfterTransactionCompletionProcess", false, loader);
      return new Completion(
          receiver, queue, queue.getReturnType().getMethod("registerProcess", callback), callback);
    }
  }

  private record Completion(Method receiver, Method queue, Method register, Class<?> callback) {
    void register(Object session, Runnable action) {
      Object target = invoke(receiver, session);
      if (queue != null) target = invoke(queue, target);
      Object callbackProxy =
          Proxy.newProxyInstance(
              callback.getClassLoader(),
              new Class<?>[] {callback},
              (proxy, method, args) -> {
                return switch (method.getName()) {
                  case "doAfterTransactionCompletion" -> {
                    action.run();
                    yield null;
                  }
                  case "equals" -> proxy == args[0];
                  case "hashCode" -> System.identityHashCode(proxy);
                  case "toString" -> "Ratchet returning collection cache cleanup";
                  default -> throw new UnsupportedOperationException(method.getName());
                };
              });
      invoke(register, target, callbackProxy);
    }
  }
}
