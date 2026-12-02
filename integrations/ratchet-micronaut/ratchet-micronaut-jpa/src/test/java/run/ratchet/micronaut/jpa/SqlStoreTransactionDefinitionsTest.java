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
package run.ratchet.micronaut.jpa;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

import io.micronaut.transaction.TransactionDefinition;
import io.micronaut.transaction.TransactionOperations;
import io.micronaut.transaction.TransactionStatus;
import java.lang.reflect.InvocationTargetException;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import run.ratchet.tck.store.sql.SqlStoreTransactionInventory;

class SqlStoreTransactionDefinitionsTest {
  @ParameterizedTest
  @ValueSource(strings = {"Mysql", "Oracle", "Postgresql", "Sqlserver"})
  void resolvesEveryStoreSpiSignatureWithAnActiveTransaction(String vendor) throws Exception {
    var composite = SqlStoreTransactionInventory.composite(vendor);
    var constructor = Class.forName(composite.getName() + "Impl").getDeclaredConstructor();
    assertTrue(constructor.trySetAccessible());
    var transactions = mock(TransactionOperations.class);
    doReturn(Optional.of(mock(TransactionStatus.class))).when(transactions).findTransactionStatus();
    var seen = new AtomicReference<TransactionDefinition>();
    var stopBeforeStore = new IllegalStateException("captured transaction definition");
    doAnswer(
            call -> {
              seen.set(call.getArgument(0));
              throw stopBeforeStore;
            })
        .when(transactions)
        .execute(any(), any());
    var proxy =
        RatchetTransactionalStoreProxy.createProxy(
            constructor.newInstance(), composite, transactions);
    for (var entry : SqlStoreTransactionInventory.pins(composite).entrySet()) {
      var pin = entry.getValue();
      seen.set(null);
      if (pin.capabilityLookup()) {
        assertEquals(Optional.empty(), pin.method().invoke(proxy, pin.arguments()));
        assertNull(seen.get());
      } else {
        var thrown =
            assertThrows(
                InvocationTargetException.class,
                () -> pin.method().invoke(proxy, pin.arguments()),
                entry.getKey());
        assertSame(stopBeforeStore, thrown.getCause(), entry.getKey());
        pin.assertRollbackRules(seen.get()::rollbackOn);
        assertEquals(
            pin.transaction().name(), seen.get().getPropagationBehavior().name(), entry.getKey());
      }
    }
  }
}
