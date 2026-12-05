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
package run.ratchet.tck.store.sql;

import static org.junit.jupiter.api.Assertions.*;

import jakarta.annotation.PostConstruct;
import jakarta.interceptor.InvocationContext;
import jakarta.transaction.NotSupportedException;
import jakarta.transaction.SystemException;
import jakarta.transaction.TransactionRequiredException;
import jakarta.transaction.TransactionSynchronizationRegistry;
import jakarta.transaction.Transactional;
import jakarta.transaction.Transactional.TxType;
import jakarta.transaction.TransactionalException;
import jakarta.transaction.UserTransaction;
import java.lang.reflect.Array;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.Supplier;
import run.ratchet.api.exception.DuplicateIdempotencyKeyException;
import run.ratchet.store.BusinessKeyReservationConflictException;
import run.ratchet.store.spi.JobStore;
import run.ratchet.store.spi.ResourcePermitStore;
import run.ratchet.store.spi.TransactionalCompletionStore;

/** Per-test-thread observations taken inside the container's transaction interceptor. */
public final class CdiStoreTransactionProbe {
  private static final ThreadLocal<CdiStoreTransactionProbe> ACTIVE = new ThreadLocal<>();
  private final JobStore store;
  private final TransactionSynchronizationRegistry registry;
  private Method observedMethod;
  private TxType observedType;
  private Object observedTransaction;
  private RuntimeException injectedFailure;

  public CdiStoreTransactionProbe(JobStore store, TransactionSynchronizationRegistry registry) {
    this.store = store;
    this.registry = registry;
  }

  public static Object intercept(InvocationContext invocation, TxType type) throws Exception {
    var probe = ACTIVE.get();
    if (probe == null) return invocation.proceed();
    probe.observedMethod = invocation.getMethod();
    probe.observedType = type;
    probe.observedTransaction = probe.registry.getTransactionKey();
    if (probe.injectedFailure != null) throw probe.injectedFailure;
    var result = invocation.getMethod().getReturnType();
    return result.isPrimitive() && result != void.class
        ? Array.get(Array.newInstance(result, 1), 0)
        : null;
  }

  private Class<?> composite() throws ClassNotFoundException {
    var composite = SqlStoreTransactionInventory.composite();
    assertTrue(composite.isInstance(store), composite::getName);
    return composite;
  }

  public void checkLifecycle(UserTransaction user, Supplier<Object> constructionTransaction)
      throws Exception {
    var composite = composite();
    var callback = Class.forName(composite.getName() + "Impl").getDeclaredMethod("initialize");
    assertNotNull(callback.getAnnotation(PostConstruct.class));
    assertNull(callback.getAnnotation(Transactional.class));
    user.begin();
    try {
      Object caller = registry.getTransactionKey();
      assertNotNull(caller);
      assertEquals(caller, constructionTransaction.get());
    } finally {
      user.rollback();
    }
  }

  public void checkCompletion(UserTransaction user) {
    checkCompletion(rollbackWith(user));
  }

  public void checkCompletion(Consumer<Runnable> rollback) {
    var completion = store.capability(TransactionalCompletionStore.class).orElseThrow();
    var missing = assertThrows(TransactionalException.class, completion::requireJoinedTransaction);
    assertInstanceOf(TransactionRequiredException.class, missing.getCause());
    SqlStoreCompletionTransaction.verify(store, rollback);
  }

  private static Consumer<Runnable> rollbackWith(UserTransaction user) {
    return work -> {
      try {
        user.begin();
        try {
          work.run();
        } finally {
          user.rollback();
        }
      } catch (SystemException | NotSupportedException e) {
        throw new AssertionError(e);
      }
    };
  }

  public void checkBindings(UserTransaction user) throws Exception {
    checkBindings(rollbackWith(user));
  }

  public void checkBindings(Consumer<Runnable> rollback) throws Exception {
    var pins = SqlStoreTransactionInventory.pins(composite());
    rollback.accept(
        () -> {
          var caller = registry.getTransactionKey();
          assertNotNull(caller);
          for (var entry : pins.entrySet()) {
            var pin = entry.getValue();
            assertDoesNotThrow(() -> capture(pin, null), entry.getKey());
            assertNotNull(observedMethod, entry.getKey());
            assertEquals(pin.method().getName(), observedMethod.getName(), entry.getKey());
            assertArrayEquals(
                pin.method().getParameterTypes(),
                observedMethod.getParameterTypes(),
                entry.getKey());
            assertEquals(pin.transaction(), observedType, entry.getKey());
            assertNotNull(observedTransaction, entry.getKey());
            if (pin.transaction() == TxType.REQUIRES_NEW)
              assertNotEquals(caller, observedTransaction, entry.getKey());
            else assertEquals(caller, observedTransaction, entry.getKey());
            assertEquals(caller, registry.getTransactionKey(), entry.getKey());
          }
        });
    assertNull(registry.getTransactionKey());
    for (String signature :
        List.of(
            "findResourcesWithWaiters(String,int)",
            "getPermitRetryDelay(String)",
            "retryClaim(ClaimRetry)")) {
      capture(pins.get(signature), null);
      assertEquals(TxType.REQUIRED, observedType, signature);
      assertNotNull(observedTransaction, signature);
      assertNull(registry.getTransactionKey(), signature);
    }
    var permits = store.capability(ResourcePermitStore.class).orElseThrow();
    assertNotNull(permits.findResourcesWithWaiters(null, 1));
    assertTrue(permits.getPermitRetryDelay("unconfigured-boundary-probe") >= 0);
  }

  public void checkRollbackExceptions(UserTransaction user) throws Exception {
    var composite = composite();
    for (var pin : SqlStoreTransactionInventory.pins(composite).values()) {
      if (!pin.method().getName().equals("create")
          && !pin.method().getName().equals("createOrAdvance")) continue;
      checkFailure(pin, user, new DuplicateIdempotencyKeyException("key"), false);
      checkFailure(
          pin,
          user,
          new BusinessKeyReservationConflictException("key"),
          !pin.method().getName().equals("create"));
      checkFailure(pin, user, new IllegalStateException("control"), true);
    }
  }

  private void checkFailure(
      SqlStoreTransactionInventory.Pin pin,
      UserTransaction user,
      RuntimeException failure,
      boolean rollback)
      throws Exception {
    user.begin();
    try {
      var thrown = assertThrows(InvocationTargetException.class, () -> capture(pin, failure));
      assertSame(failure, thrown.getCause());
      assertEquals(rollback, registry.getRollbackOnly(), pin.method().toString());
    } finally {
      user.rollback();
    }
  }

  private void capture(SqlStoreTransactionInventory.Pin pin, RuntimeException failure)
      throws Exception {
    observedMethod = null;
    observedType = null;
    observedTransaction = null;
    injectedFailure = failure;
    ACTIVE.set(this);
    try {
      pin.method().invoke(store, pin.arguments());
    } finally {
      ACTIVE.remove();
    }
  }
}
